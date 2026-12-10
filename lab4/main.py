import asyncio
import bson
import dotenv
import json
import motor
import motor.motor_asyncio
import logging
import random
import redis.asyncio as aioredis
from openai import OpenAI
import os
import sys

from aiogram import BaseMiddleware, Bot, Dispatcher
from aiogram.filters import CommandStart, Command
from aiogram.enums import ParseMode
from aiogram.methods import DeleteWebhook
from aiogram.types import Message

START_TEXT = [
    "Вітаємо в боті по пошуку нерухомості! й рієлторів.",
    "Добрий день! Будемо раді вас бачити в боті по пошуку квартир й агентів з нерухомості.",
    "Раді вас бачити з запитом на пошук нерухомості чи рієлторів.",
    "Вітаємо! Тут ви можете знайти необхідну інформацію про пропозиції з нерухомості!"
]
HELP_TEXT = (
    "Щоб знайти пропозиції або рієлторів, "
    "вам необхідно написати запит з описом того, що бажаєте знайти. "
    "Цей запит не повинен бути занадто складним (декілька речень, складні речення, фразіологізми тощо), "
    "але й не повинен складатись з одного слова.\n\n"
    "Щоб обрити зі списку те, що вам потрібно, необхідно вказати прикмети, "
    "які відносяться до пропозиції (прикметники, назва, ім'я, але не місце в списку). "
    "Якщо прикмети будуть належати й до інших пропозиій, то необхідно буде переписати запит. "
    "Є можливість вийти з цього стану, якщо напишите, що жодна пропозиція не підходить.\n\n"
    "Коли було обрано пропозицію, то потрібно буде підтвердити свій вибір. "
    "Бажано, щоб він був мінімальним (так або ні), але можете вводити більш складні запити.\n\n"
    "Бажаємо успіхів!"
)
DATA_NOT_FOUND_TEXT = [
    "На жаль, не змогли знайти те, що вам необхідно.",
    "Не було знайдено пропозицій, які ви бажали побачити.",
    "Схоже, що ідеально підходящих для вас пропозицій нема."
]
BAD_REQUEST_TEXT = [
    "На жаль, ми з таким не працюємо.",
    "Не маємо інформацію про те, що ви шукаєте.",
    "На жаль, працюємо лише з пошуком нерухомості й рієлторів."
]
TOO_COMPLEX_REQUEST_TEXT = [
    "Достатньо складно обробити цей запит. Спробуйте зробити його більш легшим.",
    "Цікаво, але не можу обрити цей запит. Зробіть його трошки легшим.",
    "Чомусь не можу зрозуміти ваших бажань. Спробуйте полегшити запит."
]
FAILURE_SELECTING_TEXT = [
    "Прикро, що не сподобались пропозиції. Можете спробувати ще раз знайти.",
    "Мабуть, поки нема того, що бажаєте. Зачекайте трошки чи введіть інший запит.",
    "Добре, спробуємо додати пропозицію, які будуть вам підходити більше. Зараз можете пошукати інші."
]
SELECT_DATA_TEXT = [
    "Ось пропозиції, які вдалось знайти! Напишіть, яка вам більше подобаєтсья.",
    "Вийшло знайти такі пропозиції!",
    "За вашим запитом було знайдено наступні дані.",
]
NOT_UNDERSTANDABLE_REQ_TEXT = [
    "Не можу вибрати пропозицію, яка вам потрібна. Спробуйте трошки переробити запит.",
    "Складно виявити пропозицію, яку ви бажаєте. Спробуйте трошки конкретніше її описати.",
    "Не можу зрозуміти запиту. Переробіть, будь ласка, щоб зрозумів."
]
PROOVING_TEXT = [
    "Чи цю пропозицію бажаєте обрати?",
    "Чи коректно було вибрано пропозицію?",
    "Саме ця пропозиція вас зацікавила?",
]
SUCCESS_TEXT = [
    "Вітаємо! З вами зв'яжуться найближчім часом.",
    "Супер! Тепер чекайте відповіді щодо вашої заявки!",
    "Добре, тепер вашу заявку опрацюють і зв'яжуться через деякий час.",
]
FAILURE_PROOVING_TEXT = [
    "Не можу зрозуміти вашого бажання. Будь ласка, вкажіть більш точну відповідь.",
    "Не розумію вашого вибору. Спробуйте вказати, чи бажаєте обирати, чи ні.",
]
FAILURE_SELECTING_ONE_TEXT = [
    "Ой... Тепер можете перевибрати з пропозицій.",
    "Перепрошую, тепер можете перевибрати пропозицію.",
    "Добренько, тоді можете обрати іншу пропозицію.",
]

TEXT_ANALYSIS = (
    "You are an assistant for finding real estate and realtors. "
    "You need to choose keywords that define what the user wants to find.\n"
    "It is also necessary to determine whether the "
    "user was looking for exactly that.\n"
    "The answer must be in json format in lower case. "
    "Field main_keywords is consists of city names, people names etc. "
    "It is also necessary to raise requests that are not related to this topic.\n\n"

    "Example:\n"
    "Request: Покажи мені всю нерухомість\tAnswer: {\"action\": \"search_realty\", \"keywords\": [], \"main_keywords\": []}\n"
    "Request: Покажи мені всіх рієлторів\tAnswer: {\"action\": \"search_realtor\", \"keywords\": [], \"main_keywords\": []}"
    "Request: Хочу знайти пунктуального рієлтора в Дніпрі Максима\tAnswer: {\"actiion\": \"search_realtor\", \"keywords\": [\"пунктуальний\", \"максим\", \"дніпро\"], \"main_keyqirds\": [\"максим\", \"дніпро\"]}\n"
    "Request: Шукаю будинок під Києвом поруч з озером\tAnswer: {\"action\": \"search_realty\", \"keywords\": [\"будинок\", \"київ\", \"озеро\"], \"main_keyqirds\": [\"київ\"]}\n"
    "Request: Так, це саме те, що мені потрібно\tAnswer: {\"action\": \"agreement\"}\n"
    "Request: Ні, мені цей варіант не підходить\tAnswer: {\"action\": \"disagreement\"}\n"
    "Request: Хочу знайти автівку!\tAnswer: {\"action\": \"bad_request\"}\n"
    "Request: Шукаю автомеханіка чи слюсаря, щоб відремонтував мою машину.\tAnswer: {\"action\": \"bad_request\"}\n"
)

class ParamsMiddleware(BaseMiddleware):
    def __init__(
        self, 
        db: motor.MotorDatabase, 
        redis: aioredis.Redis,
        api: OpenAI
    ):
        self._db = db
        self._redis = redis
        self._api = api


    async def __call__(self, handler, event, data):
        data |= {
            "db": self._db, 
            "redis": self._redis,
            "api": self._api
        }

        try:
            return await handler(event, data)
        except Exception as ex_:
            print(f" error in handler: {ex_}")


dp = Dispatcher()


@dp.message(CommandStart())
async def start(message: Message, redis: aioredis.Redis):
    user_id = str(message.from_user.id)
    await redis.hset(user_id, mapping={"state": 0})
    await message.answer(
        random.choice(START_TEXT) + "\n\n" + HELP_TEXT
    )


@dp.message(Command("get_requests"))
async def get_requests(message: Message, db: motor.MotorDatabase):
    text = "Список всіх запитів:\n\n"
    async for el in db.requests.find({}):
        text += (
            f"ID: {el['_id']}\n"
            f"ID користувача: [{el['user_id']}](tg://user?id={el['user_id']})\n"
            f"Нік: {el['name']}\n"
            f"Юзернейм: @{el['username']}\n"
            f"Колекція: {el['collection']}\n"
            f"ID пропозиції: {el['selected_id']}\n\n"
        )
    await message.answer(text, parse_mode=ParseMode.MARKDOWN)


@dp.message(Command("get_request"))
async def get_request(message: Message, db: motor.MotorDatabase):
    try:
        id_ = message.text.split(" ")[1]
        id_ = bson.ObjectId(id_)
    except:
        await message.answer("Необхідно вказати в правильному форматі")
        return
    
    data = await db.requests.find_one({"_id": id_})
    if not data:
        await message.answer(f"Нема заявки з таким ID: {id_}")

    collection = data["collection"]
    selected_id = data["selected_id"]
    req_data = await db[collection].find_one({"_id": selected_id})
    if not req_data:
        await message.answer(f"Нема даних з таким ID: {collection} {selected_id}")

    await message.answer(
        f"ID: {data['_id']}\n"
        f"ID користувача: [{data['user_id']}](tg://user?id={data['user_id']})\n"
        f"Нік: {data['name']}\n"
        f"Юзернейм: @{data['username']}\n"
        f"Колекція: {data['collection']}\n"
        f"ID пропозиції: {data['selected_id']}\n\n"
        f"{req_data['name']}\nОпис: {req_data['description']}",
        parse_mode=ParseMode.MARKDOWN
    )


@dp.message(Command("clear_requests"))
async def clear_requests(message: Message, db: motor.MotorDatabase):
    await db.requests.delete_many({})
    await message.answer("Було видалено всі заявки")


@dp.message()
async def handle_message(
    message: Message, 
    db: motor.MotorDatabase, 
    redis: aioredis.Redis,
    api: OpenAI
):
    user_id = str(message.from_user.id)
    hashed = await redis.hgetall(user_id)
    state = hashed[b"state"]
    result = api.chat.completions.create(
        model="gpt-3.5-turbo",
        messages=[
            {
                "role": "system",
                "content": TEXT_ANALYSIS
            }, {
                "role": "user",
                "content": message.text
            }
        ]
    ).choices[0].message.content
    result = json.loads(result)

    logging.info(f"State: {state} - processed: {result}")

    if state == b"0":
        if result["action"] == "bad_request":
            await message.answer(random.choice(BAD_REQUEST_TEXT))
            return
        
        collection = {
            "search_realty": "apartments", 
            "search_realtor": "workers"
        }.get(result["action"])

        if not collection:
            await message.answer(random.choice(TOO_COMPLEX_REQUEST_TEXT))
            return

        keywords = result["keywords"]
        main_keywords = result.get("main_keywords")
        query = {}

        if keywords:
            query = {"metadata": {"$in": keywords}}
        if main_keywords:
            query = {"metadata": {"$all": main_keywords}}

        data = await db[collection].find(query).to_list(None)

        if not data and not main_keywords:
            data = await db[collection].find({}).to_list(None)

        if not data:
            await message.answer(random.choice(DATA_NOT_FOUND_TEXT))
            return

        ids = []
        text = random.choice(SELECT_DATA_TEXT) + "\n\n"

        for el in data:
            ids.append(str(el["_id"]))
            text += (
                f"{el['name']}\n"
                f"Опис: {el['description']}\n\n"
            )
        
        await redis.hset(user_id, mapping={
            "state": 1,
            "collection": collection,
            "ids": ":".join(ids)
        })
        await message.answer(text)
    elif state == b"1":
        if result["action"] == "disagreement":
            await redis.hset(user_id, mapping={"state": 0})
            await message.answer(random.choice(FAILURE_SELECTING_TEXT))
            return
        elif result["action"] in ["agreement", "bad_request"]:
            await message.answer(random.choice(NOT_UNDERSTANDABLE_REQ_TEXT))
            return

        search_words = result["keywords"] + result["main_keywords"]
        hashed = await redis.hgetall(user_id)
        ids = hashed[b"ids"].decode()
        idsq = [bson.ObjectId(id_) for id_ in ids.split(":")]
        collection = hashed[b"collection"].decode()
        data = await db[collection].find({
            "_id": {"$in": idsq}, "metadata": {"$in": search_words}
        }).to_list(None)

        if len(data) == 1:
            ad = data[0]
            await redis.hset(user_id, mapping={
                "state": 2,
                "collection": collection,
                "ids": ids,
                "selected_id": str(ad["_id"])
            })
            await message.answer(
                random.choice(PROOVING_TEXT) + "\n\n" +
                f"{ad['name']}\nОпис: {ad['description']}"
            )
        else:
            await message.answer(random.choice(NOT_UNDERSTANDABLE_REQ_TEXT))
    elif state == b"2":
        hashed = await redis.hgetall(user_id)
        collection = hashed[b"collection"].decode()

        if result["action"] == "disagreement":
            text = random.choice(FAILURE_SELECTING_ONE_TEXT) + "\n\n"
            ids = hashed[b"ids"].decode()
            idsq = [bson.ObjectId(id_) for id_ in ids.split(":")]
            data = await db[collection].find({
                "_id": {"$in": idsq}
            }).to_list(None)
            text += "\n".join([f"{el['name']}\n{el['description']}\n" for el in data])
            await redis.hset(user_id, mapping={
                "state": 1,
                "collection": collection,
                "ids": ids
            })
            await message.answer(text)
        elif result["action"] == "agreement":
            selected_id = hashed[b"selected_id"].decode()
            await db.requests.insert_one({
                "user_id": user_id,
                "name": message.from_user.full_name,
                "username": message.from_user.username,
                "selected_id": bson.ObjectId(selected_id),
                "collection": collection
            })
            await redis.hset(user_id, mapping={"state": 0})
            await message.answer(random.choice(SUCCESS_TEXT))
        else:
            await message.answer(random.choice(FAILURE_PROOVING_TEXT))


async def on_shutdown(bot: Bot):
    await bot.session.close()


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format=("%(asctime)s - %(module)s - " 
             "%(levelname)s - %(funcName)s: "
             "%(lineno)d - %(message)s"),
        datefmt="%H:%M:%S",
        stream=sys.stdout
    )
    dotenv.load_dotenv()
    token = os.getenv("TOKEN")
    url = os.getenv("DBURL")
    dbname = os.getenv("DBNAME")

    redis = aioredis.Redis()
    client = motor.motor_asyncio.AsyncIOMotorClient(url)
    db = client[dbname]
    api = OpenAI()

    dp.message.middleware(ParamsMiddleware(db, redis, api))
    dp.shutdown.register(on_shutdown)

    bot = Bot(token=token)
    
    await bot(DeleteWebhook(drop_pending_updates=True))
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())