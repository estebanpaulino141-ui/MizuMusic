import asyncio
import json
import logging
import os
import re

from dotenv import load_dotenv

load_dotenv()

import asyncpg
import discord
from discord.ext import commands
from google import genai

# Configuration
DISCORD_TOKEN = os.getenv('DISCORD_TOKEN')
GEMINI_KEY = os.getenv('GEMINI_KEY')
DATABASE_URL = os.getenv('DATABASE_URL')
GEMINI_MODEL = os.getenv('GEMINI_MODEL', 'gemini-3.5-flash-lite')
PREFIX = os.getenv('BOT_PREFIX', '!')

logging.basicConfig(level=logging.INFO, format='%(asctime)s | %(levelname)s | %(name)s | %(message)s')
log = logging.getLogger('MizuMusic')

for variable, value in [('DISCORD_TOKEN', DISCORD_TOKEN), ('GEMINI_KEY', GEMINI_KEY), ('DATABASE_URL', DATABASE_URL)]:
    if not value:
        raise RuntimeError(f'Falta la variable de entorno {variable}.')

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix=PREFIX, intents=intents, help_command=None)
gemini = genai.Client(api_key=GEMINI_KEY)
db_pool: asyncpg.Pool | None = None

SYSTEM_PROMPT = (
    'Eres MizuMusic, un asistente útil integrado en Discord. Responde en español de forma clara y amable. '
    'Ayuda con programación, creación de aplicaciones Android y desarrollo de videojuegos. '
    'Si no sabes algo, dilo con honestidad y no inventes resultados.'
)

async def setup_database() -> None:
    global db_pool
    db_pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, command_timeout=30, ssl='require')
    async with db_pool.acquire() as connection:
        await connection.execute('''
            CREATE TABLE IF NOT EXISTS user_memory (
                user_id BIGINT PRIMARY KEY,
                messages JSONB NOT NULL DEFAULT '[]'::jsonb,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        ''')
    log.info('PostgreSQL conectado y tabla de memoria preparada.')

async def get_history(user_id: int) -> list[dict]:
    assert db_pool is not None
    async with db_pool.acquire() as connection:
        row = await connection.fetchrow('SELECT messages FROM user_memory WHERE user_id = $1', user_id)
    if not row:
        return []
    messages = row['messages']
    return messages if isinstance(messages, list) else json.loads(messages)

async def save_history(user_id: int, messages: list[dict]) -> None:
    assert db_pool is not None
    messages = messages[-12:]
    async with db_pool.acquire() as connection:
        await connection.execute('''
            INSERT INTO user_memory (user_id, messages, updated_at)
            VALUES ($1, $2::jsonb, NOW())
            ON CONFLICT (user_id)
            DO UPDATE SET messages = EXCLUDED.messages, updated_at = NOW()
        ''', user_id, json.dumps(messages, ensure_ascii=False))

async def delete_history(user_id: int) -> None:
    assert db_pool is not None
    async with db_pool.acquire() as connection:
        await connection.execute('DELETE FROM user_memory WHERE user_id = $1', user_id)

async def search_music(query: str) -> str:
    """Busca canciones por coincidencia aproximada y devuelve enlaces."""
    from difflib import SequenceMatcher
    from urllib.parse import urlencode, quote_plus
    from urllib.request import Request, urlopen

    def fetch_results() -> list[dict]:
        params = urlencode({"term": query, "entity": "song", "limit": 25, "media": "music"})
        request = Request(
            f"https://itunes.apple.com/search?{params}",
            headers={"User-Agent": "MizuMusic/1.0"}
        )
        with urlopen(request, timeout=12) as response:
            return json.loads(response.read().decode("utf-8")).get("results", [])

    try:
        results = await asyncio.to_thread(fetch_results)
    except Exception:
        log.exception("Falló la búsqueda musical.")
        return "No pude consultar el catálogo musical ahora mismo. Inténtalo de nuevo."

    if not results:
        return f"No encontré una coincidencia clara para **{query}**. [Buscar en YouTube](https://www.youtube.com/results?{urlencode({'search_query': query})})"

    needle = query.casefold().strip()
    ranked = []
    for item in results:
        title = item.get("trackName", "")
        artist = item.get("artistName", "")
        combined = f"{title} {artist}".casefold()
        score = max(
            SequenceMatcher(None, needle, combined).ratio(),
            SequenceMatcher(None, needle, title.casefold()).ratio(),
            SequenceMatcher(None, needle, artist.casefold()).ratio() * 0.82,
        )
        ranked.append((score, item))
    ranked.sort(key=lambda pair: pair[0], reverse=True)

    lines = [f"🎵 **Posibles coincidencias para: {query}**"]
    for score, item in ranked[:5]:
        title = item.get("trackName", "Título desconocido")
        artist = item.get("artistName", "Artista desconocido")
        apple = item.get("trackViewUrl")
        youtube = "https://www.youtube.com/results?" + urlencode({"search_query": f"{title} {artist} official"})
        confidence = "alta" if score >= 0.65 else "posible"
        line = f"• **{title}** — {artist} _(coincidencia {confidence})_"
        if apple:
            line += f" · [Apple Music/iTunes]({apple})"
        lines.append(line + f" · [YouTube]({youtube})")
    lines.append("\n*Son sugerencias automáticas; elige la versión correcta.*")
    return "\n".join(lines)


async def ask_gemini(user_id: int, question: str) -> str:
    history = await get_history(user_id)
    transcript = '\n'.join(
        f"{'Usuario' if item.get('role') == 'user' else 'MizuMusic'}: {item.get('text', '')}"
        for item in history
    )
    prompt = f'{SYSTEM_PROMPT}\n\nConversación anterior:\n{transcript or "(sin mensajes anteriores)"}\n\nUsuario: {question}\nMizuMusic:'
    response = await asyncio.to_thread(gemini.models.generate_content, model=GEMINI_MODEL, contents=prompt)
    answer = (getattr(response, 'text', None) or '').strip()
    if not answer:
        raise RuntimeError('Gemini devolvió una respuesta vacía.')
    history.extend([{'role': 'user', 'text': question}, {'role': 'assistant', 'text': answer}])
    await save_history(user_id, history)
    return answer

@bot.event
async def on_ready() -> None:
    log.info('MizuMusic está conectado como %s', bot.user)

@bot.event
async def on_message(message: discord.Message) -> None:
    if message.author.bot:
        return

    # Keep normal commands such as !hola and !pregunta working.
    await bot.process_commands(message)

    if message.content.startswith(PREFIX):
        return

    # Wake words: Mizu, MizuMusic, música, music, or standalone M.
    wake_pattern = r'(?i)\b(?:mizumusic|mizu|música|musica|music|m)\b'
    if not re.search(wake_pattern, message.content):
        return

    question = re.sub(wake_pattern, '', message.content).strip(' ,.!?¿¡:')
    if not question:
        question = '¡Hola! Me has llamado. ¿En qué puedo ayudarte?'

    music_intent = re.search(
        r"(?i)\\b(busca|buscar|encuentra|pon|reproduce|quiero escuchar|ponme|la canción|la cancion|el tema|la de)\\b",
        question
    )
    if music_intent:
        music_query = re.sub(
            r"(?i)\\b(busca|buscar|encuentra|pon|reproduce|quiero escuchar|ponme|música|musica|canción|cancion|tema|la de)\\b",
            " ",
            question
        ).strip(" ,.!?¿¡:")
        if not music_query:
            await message.reply(
                "¡Claro! 🎵 Dime el nombre, artista o alguna pista de la canción. "
                "También puedo buscarla aunque no recuerdes el título exacto."
            )
            return
        async with message.channel.typing():
            result = await search_music(music_query)
        await message.reply(result, suppress_embeds=True)
        return

    if len(question) > 4000:
        await message.reply('Tu mensaje es demasiado largo. Envíamelo en menos de 4000 caracteres.')
        return

    async with message.channel.typing():
        try:
            answer = await ask_gemini(message.author.id, question)
        except Exception:
            log.exception('Error procesando una llamada por palabra clave.')
            await message.reply('No pude responder ahora mismo. Inténtalo de nuevo en un momento.')
            return

    for start in range(0, len(answer), 1900):
        await message.reply(answer[start:start + 1900] if start == 0 else answer[start:start + 1900])


@bot.command(name='buscar', aliases=['cancion', 'musica'])
async def buscar_cancion(ctx: commands.Context, *, consulta: str) -> None:
    if len(consulta) > 250:
        await ctx.reply("La búsqueda es demasiado larga; prueba con menos texto.")
        return
    async with ctx.typing():
        resultado = await search_music(consulta)
    await ctx.reply(resultado, suppress_embeds=True)

@bot.command(name='hola')
async def hola(ctx: commands.Context) -> None:
    await ctx.reply(f'¡Hola, {ctx.author.mention}! Soy MizuMusic. 🎵')

@bot.command(name='pregunta', aliases=['ia', 'ask'])
async def pregunta(ctx: commands.Context, *, texto: str) -> None:
    if len(texto) > 4000:
        await ctx.reply('Tu pregunta es demasiado larga. Envíala en menos de 4000 caracteres.')
        return
    async with ctx.typing():
        try:
            answer = await ask_gemini(ctx.author.id, texto)
        except Exception:
            log.exception('Error procesando una pregunta de Gemini.')
            await ctx.reply('No pude consultar la IA en este momento. Revisa la configuración y los registros del servidor.')
            return
    for start in range(0, len(answer), 1900):
        chunk = answer[start:start + 1900]
        if start == 0:
            await ctx.reply(chunk)
        else:
            await ctx.send(chunk)

@bot.command(name='borrarmemoria')
async def borrar_memoria(ctx: commands.Context) -> None:
    try:
        await delete_history(ctx.author.id)
        await ctx.reply('Tu memoria de conversación se ha borrado. 🧹')
    except Exception:
        log.exception('No se pudo borrar la memoria.')
        await ctx.reply('No pude borrar tu memoria ahora mismo. Inténtalo más tarde.')

@bot.command(name='ayuda')
async def ayuda(ctx: commands.Context) -> None:
    await ctx.reply(
        '**Comandos de MizuMusic**\n'
        '`!hola` — comprobar que estoy conectado.\n'
        '`!pregunta <texto>` — hablar con la IA.\n'
        '`!borrarmemoria` — borrar tu memoria guardada.\n'
        '`!ayuda` — mostrar esta lista.\n\n'
        'Puedo encontrar canciones por título aproximado, artista o descripción y compartir enlaces. No extraigo audio de vídeos de YouTube.'
    )

async def main() -> None:
    await setup_database()
    try:
        await bot.start(DISCORD_TOKEN)
    finally:
        if db_pool is not None:
            await db_pool.close()

if __name__ == '__main__':
    asyncio.run(main())
