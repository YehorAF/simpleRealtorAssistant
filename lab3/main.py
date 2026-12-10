import asyncio
import bson
import dotenv
import motor
import motor.motor_asyncio
import random
import redis.asyncio as aioredis
import pickle
from sklearn.pipeline import Pipeline
import spacy
import os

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
SEARCH_RESULT_TEXT = [
    "Тепер можете ввести запит на пошук необхідної пропозиції.",
    "Зараз маєте можливість ввести запит, щоб знайти потрібну пропозицію.",
    "Спробуйте написати запит, щоб знайти нерухомість або рієлтора."
]
DATA_NOT_FOUND_TEXT = [
    "На жаль, не змогли знайти те, що вам необхідно.",
    "Не було знайдено пропозицій, які ви бажали побачити.",
    "Схоже, що ідеально підходящих для вас пропозицій нема."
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

class ParamsMiddleware(BaseMiddleware):
    def __init__(
        self, 
        db: motor.MotorDatabase, 
        redis: aioredis.Redis,
        model,
        nlp: spacy.language.Language
    ):
        self._db = db
        self._redis = redis
        self._model = model
        self._nlp = nlp


    async def __call__(self, handler, event, data):
        data |= {
            "db": self._db, 
            "redis": self._redis, 
            "model": self._model,
            "nlp": self._nlp
        }

        try:
            return await handler(event, data)
        except Exception as ex_:
            print(f" error in handler: {ex_}")


def get_words(text: str, nlp: spacy.language.Language):
    doc = nlp(text)
    lems = []
    pos = []
    for word in doc:
        if not word.is_punct:
            lems.append(word.lemma_)
            pos.append((word.lemma_.lower(), word.pos_))

    return lems, pos    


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
    model: Pipeline,
    nlp: spacy.language.Language
):
    user_id = str(message.from_user.id)
    hashed = await redis.hgetall(user_id)
    state = hashed[b"state"]

    if state == b"0":
        lems, pos = get_words(message.text, nlp)
        search_words = list(
            filter(lambda x: x[1] in ["NOUN", "ADJ", "PROPN"], pos))
        search_words = [pos[0] for pos in search_words]
        propns = list(filter(lambda x: x[1] == "PROPN", pos))
        propns = [pos[0] for pos in propns]
        result = model.predict([" ".join(lems)])[0]
        collection = {
            1: "apartments", 
            2: "apartments",
            3: "workers",
            4: "workers"
        }.get(result)

        if not collection:
            await message.answer(random.choice(TOO_COMPLEX_REQUEST_TEXT))
            return

        if propns:
            query = {"$and": [
                {"metadata": {"$in": search_words}},
                {"metadata": {"$all": propns}}
            ]}
        else:
            query = {"metadata": {"$in": search_words}}

        data = await db[collection].find(query).to_list(None)

        if not data and not propns:
            data = await db[collection].find({}).to_list(None)
        elif not data:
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
        lems, pos = get_words(message.text, nlp)
        result = model.predict([" ".join(lems)])[0]

        if result == 5:
            await redis.hset(user_id, mapping={"state": 0})
            await message.answer(random.choice(FAILURE_SELECTING_TEXT))
            return
        elif result == 6:
            await message.answer(random.choice(NOT_UNDERSTANDABLE_REQ_TEXT))
            return

        search_words = list(
            filter(lambda x: x[1] in ["NOUN", "ADJ", "PROPN"], pos))
        search_words = [pos[0] for pos in search_words]
        hashed = await redis.hgetall(user_id)
        ids = hashed[b"ids"].decode()
        idsq = [bson.ObjectId(id_) for id_ in ids.split(":")]
        collection = hashed[b"collection"].decode()
        data = await db[collection].find({
            "_id": {"$in": idsq}, "metadata": {"$all": search_words}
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
        lems, pos = get_words(message.text, nlp)
        result = model.predict([" ".join(lems)])[0]
        hashed = await redis.hgetall(user_id)
        collection = hashed[b"collection"].decode()

        if result == 5:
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
        elif result == 6:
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
    dotenv.load_dotenv()
    token = os.getenv("TOKEN")
    url = os.getenv("DBURL")
    dbname = os.getenv("DBNAME")

    redis = aioredis.Redis()
    client = motor.motor_asyncio.AsyncIOMotorClient(url)
    db = client[dbname]
    nlp = spacy.load("uk_core_news_sm")

    with open("model.pkl", "rb") as fp:
        model = pickle.load(fp)

    dp.message.middleware(ParamsMiddleware(db, redis, model, nlp))
    dp.shutdown.register(on_shutdown)

    bot = Bot(token=token)
    
    await bot(DeleteWebhook(drop_pending_updates=True))
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())