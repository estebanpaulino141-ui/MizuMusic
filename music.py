from __future__ import annotations

import asyncio
import logging
import os
import shutil
import tempfile
from collections import deque
from pathlib import Path

import discord
from discord.ext import commands

log = logging.getLogger("MizuMusic.voice")
AUDIO_EXTENSIONS = {".mp3", ".wav", ".ogg", ".oga", ".opus", ".flac", ".m4a", ".aac"}
MAX_ATTACHMENT_BYTES = 25 * 1024 * 1024
TEMP_DIR = Path(tempfile.gettempdir()) / "mizumusic_voice"


class GuildPlayer:
    def __init__(self) -> None:
        self.queue: deque[tuple[str, str]] = deque()
        self.task: asyncio.Task | None = None
        self.voice: discord.VoiceClient | None = None
        self.current_title: str | None = None


class Music(commands.Cog):
    """Reproductor de canal de voz para archivos de audio autorizados adjuntos en Discord."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot
        self.players: dict[int, GuildPlayer] = {}

    def player_for(self, guild_id: int) -> GuildPlayer:
        if guild_id not in self.players:
            self.players[guild_id] = GuildPlayer()
        return self.players[guild_id]

    async def ensure_voice(self, ctx: commands.Context) -> discord.VoiceClient | None:
        if ctx.guild is None or not isinstance(ctx.author, discord.Member):
            await ctx.reply("Este comando solo funciona dentro de un servidor.")
            return None
        if ctx.author.voice is None or ctx.author.voice.channel is None:
            await ctx.reply("Primero entra en un canal de voz.")
            return None

        voice = ctx.guild.voice_client
        try:
            if voice and voice.is_connected():
                if voice.channel != ctx.author.voice.channel:
                    await voice.move_to(ctx.author.voice.channel)
            else:
                voice = await ctx.author.voice.channel.connect()
        except discord.ClientException:
            await ctx.reply("No pude conectarme al canal de voz. Comprueba mis permisos de Conectar y Hablar.")
            return None
        except discord.Forbidden:
            await ctx.reply("No tengo permiso para conectar y hablar en ese canal.")
            return None

        state = self.player_for(ctx.guild.id)
        state.voice = voice
        return voice

    @commands.command(name="play", aliases=["reproducir", "p"])
    @commands.guild_only()
    async def play(self, ctx: commands.Context) -> None:
        """Añade a la cola un archivo de audio adjunto al mensaje."""
        if not shutil.which("ffmpeg"):
            await ctx.reply("⚠️ FFmpeg no está instalado o no está disponible en PATH en el servidor.")
            return

        if not ctx.message.attachments:
            await ctx.reply(
                "Adjunta un archivo de audio al mensaje `!play` (MP3, WAV, OGG, OPUS, FLAC, M4A o AAC). "
                "No extraigo audio de enlaces de YouTube."
            )
            return

        attachment = ctx.message.attachments[0]
        suffix = Path(attachment.filename).suffix.lower()
        if suffix not in AUDIO_EXTENSIONS:
            await ctx.reply("Ese archivo no parece un formato de audio compatible.")
            return
        if attachment.size <= 0 or attachment.size > MAX_ATTACHMENT_BYTES:
            await ctx.reply("El archivo debe pesar entre 1 byte y 25 MB.")
            return

        voice = await self.ensure_voice(ctx)
        if voice is None:
            return

        TEMP_DIR.mkdir(parents=True, exist_ok=True)
        safe_name = Path(attachment.filename).name
        local_path = TEMP_DIR / f"{ctx.guild.id}_{ctx.message.id}_{safe_name}"
        try:
            await attachment.save(local_path)
        except (discord.HTTPException, OSError):
            log.exception("No se pudo guardar el archivo de audio adjunto.")
            await ctx.reply("No pude descargar el archivo adjunto desde Discord.")
            return

        state = self.player_for(ctx.guild.id)
        state.queue.append((str(local_path), safe_name))
        position = len(state.queue) + (1 if state.current_title else 0)
        await ctx.reply(f"🎵 Añadido a la cola: **{safe_name}** · posición {position}.")

        if state.task is None or state.task.done():
            state.task = asyncio.create_task(self.play_queue(ctx.guild.id))

    async def play_queue(self, guild_id: int) -> None:
        state = self.player_for(guild_id)
        try:
            while state.queue:
                if state.voice is None or not state.voice.is_connected():
                    break
                path, title = state.queue.popleft()
                state.current_title = title
                loop = asyncio.get_running_loop()
                finished = loop.create_future()

                def after_playback(error: Exception | None) -> None:
                    def complete() -> None:
                        if finished.done():
                            return
                        if error:
                            finished.set_exception(error)
                        else:
                            finished.set_result(None)
                    loop.call_soon_threadsafe(complete)

                try:
                    source = discord.FFmpegPCMAudio(
                        path,
                        before_options="-nostdin",
                        options="-vn",
                    )
                    state.voice.play(source, after=after_playback)
                    await finished
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Error reproduciendo %s", title)
                finally:
                    state.current_title = None
                    try:
                        os.remove(path)
                    except OSError:
                        pass
        finally:
            state.current_title = None
            state.task = None
            if not state.queue and (state.voice is None or not state.voice.is_connected()):
                self.players.pop(guild_id, None)

    @commands.command(name="skip", aliases=["saltar", "next"])
    @commands.guild_only()
    async def skip(self, ctx: commands.Context) -> None:
        state = self.players.get(ctx.guild.id)
        if state is None or state.voice is None or not state.voice.is_playing():
            await ctx.reply("No hay ninguna canción reproduciéndose.")
            return
        state.voice.stop()
        await ctx.reply("⏭️ Canción saltada.")

    @commands.command(name="pause", aliases=["pausar"])
    @commands.guild_only()
    async def pause(self, ctx: commands.Context) -> None:
        state = self.players.get(ctx.guild.id)
        if state and state.voice and state.voice.is_playing():
            state.voice.pause()
            await ctx.reply("⏸️ Reproducción pausada.")
        else:
            await ctx.reply("No hay audio reproduciéndose.")

    @commands.command(name="resume", aliases=["reanudar"])
    @commands.guild_only()
    async def resume(self, ctx: commands.Context) -> None:
        state = self.players.get(ctx.guild.id)
        if state and state.voice and state.voice.is_paused():
            state.voice.resume()
            await ctx.reply("▶️ Reproducción reanudada.")
        else:
            await ctx.reply("La reproducción no está pausada.")

    @commands.command(name="queue", aliases=["cola"])
    @commands.guild_only()
    async def queue(self, ctx: commands.Context) -> None:
        state = self.players.get(ctx.guild.id)
        if state is None or (not state.current_title and not state.queue):
            await ctx.reply("🎶 La cola está vacía.")
            return
        lines = ["🎶 **Cola de MizuMusic**"]
        if state.current_title:
            lines.append(f"▶️ **Ahora:** {state.current_title}")
        lines.extend(f"{index}. {title}" for index, (_, title) in enumerate(state.queue, 1))
        await ctx.reply("\n".join(lines)[:1900])

    @commands.command(name="stop", aliases=["detener", "leave", "disconnect"])
    @commands.guild_only()
    async def stop(self, ctx: commands.Context) -> None:
        state = self.players.get(ctx.guild.id)
        voice = ctx.guild.voice_client
        if state:
            while state.queue:
                path, _ = state.queue.popleft()
                try:
                    os.remove(path)
                except OSError:
                    pass
            if state.voice and (state.voice.is_playing() or state.voice.is_paused()):
                state.voice.stop()
            if state.task and not state.task.done():
                try:
                    await asyncio.wait_for(asyncio.shield(state.task), timeout=5)
                except asyncio.TimeoutError:
                    state.task.cancel()
            state.voice = None
            self.players.pop(ctx.guild.id, None)
        if voice and voice.is_connected():
            await voice.disconnect()
            await ctx.reply("⏹️ Reproducción detenida y desconectado del canal de voz.")
        else:
            await ctx.reply("La reproducción está detenida.")


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Music(bot))
