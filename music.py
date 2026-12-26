from __future__ import annotations

import asyncio
import glob
import logging
import os
import shutil
import tempfile
from pathlib import Path
from urllib.parse import urlparse

import discord
from discord.ext import commands

log = logging.getLogger("MizuMusic.chat_audio")

AUDIO_EXTENSIONS = {
    ".mp3", ".wav", ".ogg", ".oga", ".opus",
    ".flac", ".m4a", ".aac",
}
MAX_ATTACHMENT_BYTES = 25 * 1024 * 1024
MAX_OUTPUT_BYTES = 24 * 1024 * 1024
MAX_DURATION_SECONDS = 15 * 60


def is_youtube_url(value: str) -> bool:
    try:
        host = (urlparse(value).hostname or "").lower()
        return host == "youtu.be" or host.endswith("youtube.com")
    except ValueError:
        return False


def is_creative_commons(info: dict) -> bool:
    license_name = str(info.get("license") or "").lower()
    return "creative commons" in license_name or "creativecommons" in license_name


def extract_and_download(query: str, folder: str) -> tuple[dict, str]:
    try:
        import yt_dlp
    except ImportError as exc:
        raise RuntimeError(
            "Falta yt-dlp. Instálalo con: pip install yt-dlp"
        ) from exc

    target = query if is_youtube_url(query) else f"ytsearch1:{query}"
    common = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": 30,
    }

    with yt_dlp.YoutubeDL(common) as ydl:
        result = ydl.extract_info(target, download=False)
        if not result:
            raise RuntimeError("No encontré resultados.")

        if "entries" in result:
            entries = [entry for entry in result["entries"] if entry]
            if not entries:
                raise RuntimeError("YouTube no devolvió resultados.")
            result = entries[0]

        video_url = result.get("webpage_url")
        if not video_url and result.get("id"):
            video_url = f"https://www.youtube.com/watch?v={result['id']}"

        if not video_url or not is_youtube_url(video_url):
            raise RuntimeError("No pude identificar un vídeo válido de YouTube.")

        info = ydl.extract_info(video_url, download=False)

    if not is_creative_commons(info):
        raise RuntimeError(
            "El vídeo no declara una licencia Creative Commons compatible. "
            "Solo proceso contenido propio o cuya descarga y redistribución "
            "tengas autorización para realizar."
        )

    duration = info.get("duration")
    if duration and duration > MAX_DURATION_SECONDS:
        raise RuntimeError("El audio supera el límite de 15 minutos.")

    options = {
        **common,
        "format": "bestaudio/best",
        "outtmpl": os.path.join(folder, "source.%(ext)s"),
        "overwrites": True,
        "continuedl": False,
    }

    with yt_dlp.YoutubeDL(options) as ydl:
        downloaded = ydl.extract_info(video_url, download=True)

    candidates = [
        p for p in glob.glob(os.path.join(folder, "source.*"))
        if not p.endswith((".part", ".ytdl"))
    ]
    if not candidates:
        raise RuntimeError("La descarga no produjo un archivo de audio.")

    source_path = max(candidates, key=os.path.getsize)
    if os.path.getsize(source_path) <= 0:
        raise RuntimeError("El archivo descargado está vacío.")

    return downloaded or info, source_path


class Music(commands.Cog):
    """Envía audio como mensaje de voz nativo y adjunta una copia OGG."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    async def convert_to_ogg(self, source_path: str, output_path: str) -> None:
        ffmpeg = os.getenv("FFMPEG_PATH", "ffmpeg")
        if not shutil.which(ffmpeg):
            raise RuntimeError(
                "FFmpeg no está instalado o no se encuentra en PATH."
            )

        process = await asyncio.create_subprocess_exec(
            ffmpeg, "-y", "-i", source_path,
            "-vn", "-ac", "1", "-ar", "48000",
            "-c:a", "libopus", "-b:a", "32k",
            "-application", "voip", "-f", "ogg", output_path,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await process.communicate()

        if process.returncode != 0:
            details = stderr.decode(errors="replace")[-1000:]
            raise RuntimeError(f"FFmpeg no pudo convertir el audio: {details}")

        if not os.path.isfile(output_path):
            raise RuntimeError("FFmpeg no generó el archivo OGG.")

        if os.path.getsize(output_path) > MAX_OUTPUT_BYTES:
            raise RuntimeError("El OGG supera el límite de 24 MB.")

    async def send_voice(
        self, channel_id: int, audio_path: str, filename: str
    ) -> None:
        sender = getattr(self.bot, "send_discord_voice_message", None)
        if not callable(sender):
            raise RuntimeError(
                "main.py no tiene disponible send_discord_voice_message."
            )
        await sender(channel_id, audio_path, filename)

    async def send_audio_attachment(
        self, ctx: commands.Context, ogg_path: str, title: str, artist: str
    ) -> None:
        upload = discord.File(ogg_path, filename="MizuMusic_audio.ogg")
        message = await ctx.send(
            content=(
                f"🎵 **MizuMusic — {title}**\n"
                f"👤 **Canal/artista:** {artist}\n"
                "📎 Copia OGG lista para guardar."
            ),
            file=upload,
        )

        if message.attachments:
            view = discord.ui.View(timeout=None)
            view.add_item(
                discord.ui.Button(
                    label="⬇️ Guardar audio",
                    style=discord.ButtonStyle.link,
                    url=message.attachments[0].url,
                )
            )
            await message.edit(view=view)

    async def process_youtube(
        self, ctx: commands.Context, query: str
    ) -> None:
        folder = tempfile.mkdtemp(prefix="mizumusic_")
        status = await ctx.reply(
            "🎵 **MizuMusic:** buscando y preparando el audio autorizado..."
        )

        try:
            info, source_path = await asyncio.to_thread(
                extract_and_download, query, folder
            )
            title = str(info.get("title") or "Audio")
            artist = str(
                info.get("uploader") or info.get("channel") or "Desconocido"
            )
            ogg_path = os.path.join(folder, "MizuMusic_audio.ogg")

            await self.convert_to_ogg(source_path, ogg_path)

            # Reutiliza el sistema de mensajes de voz que ya existe en main.py.
            await self.send_voice(ctx.channel.id, ogg_path, f"{title}.ogg")

            # Se adjunta una copia OGG con un enlace directo al archivo de Discord.
            await self.send_audio_attachment(ctx, ogg_path, title, artist)

            await status.edit(
                content="✅ **MizuMusic:** mensaje de voz y archivo enviados."
            )

        except Exception as exc:
            log.exception("Falló el procesamiento de audio.")
            await status.edit(
                content=f"❌ **MizuMusic:** {str(exc)[:1400]}"
            )
        finally:
            shutil.rmtree(folder, ignore_errors=True)

    @commands.command(name="play", aliases=["reproducir", "p"])
    @commands.guild_only()
    async def play(
        self, ctx: commands.Context, *, query: str | None = None
    ) -> None:
        # Conserva el modo anterior: !play con un archivo adjunto.
        if ctx.message.attachments and not query:
            attachment = ctx.message.attachments[0]
            suffix = Path(attachment.filename).suffix.lower()

            if suffix not in AUDIO_EXTENSIONS:
                await ctx.reply(
                    "❌ **MizuMusic:** formato no compatible. "
                    "Usa MP3, WAV, OGG, OPUS, FLAC, M4A o AAC."
                )
                return

            if attachment.size <= 0 or attachment.size > MAX_ATTACHMENT_BYTES:
                await ctx.reply(
                    "❌ **MizuMusic:** el archivo debe pesar entre 1 byte y 25 MB."
                )
                return

            folder = tempfile.mkdtemp(prefix="mizumusic_")
            path = os.path.join(folder, "attachment" + suffix)

            try:
                async with ctx.typing():
                    await attachment.save(path)
                    await self.send_voice(
                        ctx.channel.id, path, Path(attachment.filename).name
                    )
                await ctx.reply(
                    "🎵 **MizuMusic:** mensaje de voz enviado correctamente."
                )
            except Exception as exc:
                log.exception("No se pudo enviar el adjunto como mensaje de voz.")
                await ctx.reply(f"⚠️ **MizuMusic:** {str(exc)[:1200]}")
            finally:
                shutil.rmtree(folder, ignore_errors=True)
            return

        if not query:
            await ctx.reply(
                "🎵 **MizuMusic**\n"
                "Usa `!play nombre de canción` o `!play URL`.\n"
                "También puedes adjuntar un audio a `!play`."
            )
            return

        await self.process_youtube(ctx, query)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Music(bot))
