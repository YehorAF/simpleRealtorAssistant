import dotenv
import os

import streamlit as st
from streamlit_mic_recorder import mic_recorder

from utils import SpeechRecognizer, SpeechTranslater, WorkWithOpenAi


dotenv.load_dotenv()

api_key = os.getenv("KEY")
api = WorkWithOpenAi(api_key)


def send_message(user_msg: str):
    # зчитуємо тип чата
    chat = st.session_state.chat_radio
    if chat == "chat":
        # надсилаємо запит до мовної моделі
        answer = api.send_data(user_msg)
    else:
        answer = user_msg

    # зчитуємо тип відповіді
    format = st.session_state.answer_radio
    if format == "voice":
        # формування голосової відповіді
        with SpeechTranslater("assistant", answer) as translater:
            fname = translater.convert()

            with open(fname, "rb") as fp:
                data = fp.read()
        # додавання голосового повідомлення
        st.session_state.messages.append(("assistant", data, "voice"))
    else:
        # додавання текстового повідолмення
        st.session_state.messages.append(("assistant", answer, "text"))

    set_messages()


def set_messages():
    # контейнер
    global msg_box

    # видаляємо всі елементи в контейнері
    msg_box.empty()

    # проходимося по всіх повідомленнях
    for user, msg, msg_type in st.session_state.messages:
        if msg_type == "text":
            # надсилаємо текстове повідомлення
            msg_box.chat_message(user).write(msg)
        else:
            # надсилаємо голосове повідомлення
            msg_box.chat_message(user).audio(msg)


def record():
    # записані з мікрофона дані
    audio = st.session_state.recorder_output
    if audio:
        # додавання даних до повідомлень
        st.session_state.messages.append(("user", audio["bytes"], "voice"))

        # конвертація даних у текст
        with SpeechRecognizer("user", audio["bytes"], format="wav") as recognizer:
            recognizer.save()
            recognizer.set_to_wav()
            data = recognizer.recognize()

        send_message(data)


# ініціалізація масива для збереження повідомлень
if "messages" not in st.session_state:
    st.session_state.messages = []

st.title("ЕхоБот")

# створення конопок типу radio і
# додавання функції для підстановки повідомлень
# після зміни значень
chat_radio = st.sidebar.radio(
    label="Тип чату", 
    options=["chat", "echo"],
    key="chat_radio",
    on_change=set_messages
)
answer_radio = st.sidebar.radio(
    label="Формат відповіді", 
    options=["text", "voice"],
    key="answer_radio",
    on_change=set_messages
)

# ствоерння контейнеру з повідомленнями
msg_box = st.container(height=600)

# створення форми для введення даних
msg_input = st.chat_input(
    placeholder="Напишіть щось",
    key="chat_input"
)

# якщо є дані з форми введення
if msg_input:

    # додавання нового повідомлення
    st.session_state.messages.append(("user", msg_input, "text"))

    # надсилання повідомлення для обробки
    send_message(msg_input)

# ініціалізація функції зчитування голосу
audio = mic_recorder(
    start_prompt="⏺️",stop_prompt="⏹️",key="recorder", callback=record)