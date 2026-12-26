from __future__ import annotations

import logging
import os
import tempfile
from pathlib import Path

import discord
from discord.ext import commands

log = logging.getLogger('MizuMusic.chat_audio')
AUDIO_EXTENSIONS = {'.mp3', '.wav', '.ogg', '.oga', '.opus', '.flac', '.m4a', '.aac'}
MAX_ATTACHMENT_BYTES = 25 * 1024 * 1024


class Music(commands.Cog):
    """Envía adjuntos de audio como mensajes de voz nativos en el chat."""

    def __init__(self, bot: commands.Bot) -> None:
        self.bot = bot

    @commands.command(name='play', aliases=['reproducir', 'p'])
    @commands.guild_only()
    async def play(self, ctx: commands.Context) -> None:
        if not ctx.message.attachments:
            await ctx.reply('Adjunta un archivo de audio al mensaje !play para enviarlo como mensaje de voz.')
            return

        attachment = ctx.message.attachments[0]
        suffix = Path(attachment.filename).suffix.lower()
        if suffix not in AUDIO_EXTENSIONS:
            await ctx.reply('Formato no compatible. Usa MP3, WAV, OGG, OPUS, FLAC, M4A o AAC.')
            return
        if attachment.size <= 0 or attachment.size > MAX_ATTACHMENT_BYTES:
            await ctx.reply('El archivo debe pesar entre 1 byte y 25 MB.')
            return

        sender = getattr(self.bot, 'send_discord_voice_message', None)
        if not callable(sender):
            await ctx.reply('⚠️ El envío de mensajes de voz no está disponible ahora mismo.')
            return

        handle = tempfile.NamedTemporaryFile(delete=False, suffix=suffix)
        path = handle.name
        handle.close()
        try:
            async with ctx.typing():
                await attachment.save(path)
                await sender(ctx.channel.id, path, Path(attachment.filename).name)
        except (discord.HTTPException, OSError, RuntimeError, ValueError) as exc:
            log.exception('No se pudo enviar el adjunto como mensaje de voz.')
            await ctx.reply(f'⚠️ No pude enviar ese audio: {exc}')
        except Exception:
            log.exception('Error inesperado al crear el mensaje de voz.')
            await ctx.reply('⚠️ Ocurrió un error al preparar el mensaje de voz.')
        finally:
            try:
                os.remove(path)
            except OSError:
                log.warning('No se pudo eliminar el archivo temporal %s', path)


async def setup(bot: commands.Bot) -> None:
    await bot.add_cog(Music(bot))
