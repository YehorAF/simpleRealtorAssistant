# main.py - використовуємо для запуску Телеграм бота

import asyncio
import dotenv
from redis.asyncio import Redis
import os

from aiogram import BaseMiddleware, Bot, Dispatcher
from aiogram.enums import ParseMode, ContentType
from aiogram.filters import CommandStart
from aiogram.methods import DeleteWebhook
from aiogram.types import Message, FSInputFile

from utils import WorkWithOpenAi, SpeechRecognizer, SpeechTranslater,\
    COMMANDS, COMMANDS_DATA


# вкиористовуємо для передачі параметрів у функції
# й обробки виключень
class ParamsMiddleware(BaseMiddleware):
    def __init__(self, api: WorkWithOpenAi, redis: Redis) -> None:
        self._api = api
        self._redis = redis


    async def __call__(self, handler, event, data):
        data |= {"api": self._api, "redis": self._redis}

        try:
            return await handler(event, data)
        except Exception as ex_:
            print(f" error in handler: {ex_}")


dp = Dispatcher()


@dp.message(CommandStart())
async def start(message: Message, redis: Redis):
    # базові налаштування
    await redis.hset(str(message.from_user.id), mapping={
        "answer": "text",
        "chat": "chat"
    })
    await message.answer(
        (f"Доброго дня! Ви маєте наступні команди:\n"
         "голос - відповідь у форматі голосового повідомлення\n"
         "текст - відповідь у форматі тексту\n"
         "чат - використовувати ChatGPT\n"
         "ехо - відправлення ваших повідомлень від бота")
    )


@dp.message()
async def handle_message(message: Message, api: WorkWithOpenAi, redis: Redis):
    user_id = str(message.from_user.id)

    # якщо голосове повідомлення
    if message.content_type == ContentType.VOICE:
        # отримуємо файл з телеграм
        file = await message.bot.get_file(message.voice.file_id)

        #зчитування даних з файла
        data = (await message.bot.download_file(file.file_path)).read()

        # конвертація мовлення в текст
        with SpeechRecognizer(user_id, data) as recognizer:
            recognizer.save()
            recognizer.convert()
            data = recognizer.recognize()
    # якщо текстове повідомлення
    elif message.content_type == ContentType.TEXT:
        data = message.text.lower()
    else:
        return
    
    # отримання налаштувань користувача з Redis
    hashed = await redis.hgetall(user_id)

    # якщо було надіслано команду
    if data in COMMANDS:
        v, k = COMMANDS_DATA[data]
        hashed |= {k: v}

        # відновлення налаштувань і надсилання звіту
        await redis.hset(user_id, mapping=hashed)
        await message.answer(f"Було введено команду: {data}")
        return

    if hashed[b"chat"] == b"chat":
        # надсилання запиту до мовної моделі
        answer = api.send_data(str(data))
    else:
        answer = data

    if hashed[b"answer"] == b"text":
        # надсилання текстового повідомлення
        await message.answer(answer)
    else:
        # конвертація тексту в мовлення й відправка голосового повідомлення
        with SpeechTranslater(user_id, answer) as translater:
            fname = translater.convert()
            await message.answer_voice(FSInputFile(fname))


async def on_shutdown(bot: Bot):
    await bot.session.close()


async def main():
    dotenv.load_dotenv()
    key = os.getenv("KEY")
    token = os.getenv("TOKEN")

    api = WorkWithOpenAi(key)
    redis = Redis()

    dp.message.middleware(ParamsMiddleware(api, redis))
    dp.shutdown.register(on_shutdown)

    bot = Bot(token=token, parse_mode=ParseMode.HTML)
    
    await bot(DeleteWebhook(drop_pending_updates=True))
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())