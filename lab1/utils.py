# utils.py
from datetime import datetime
from gtts import gTTS
from openai import OpenAI
import os
import speech_recognition as sr
import subprocess


def delete_file(fname):
    try:
        os.remove(fname)
    except:
        pass


class WorkWithOpenAi:
    def __init__(self, key: str, organization: str = None) -> None:
        # ініціалізація клієнта
        self._client = OpenAI(api_key=key, organization=organization)


    def send_data(self, content: str) -> str:
        response = ""

        # запит для отримання даних від мовної моделі
        stream = self._client.chat.completions.create(
            model="gpt-3.5-turbo",
            messages=[{"role": "user", "content": content}],
            stream=True
        )
        
        # зчитування відповіді від мовної моделі
        for chunk in stream:
            if chunk.choices[0].delta.content is not None:
               response += chunk.choices[0].delta.content

        return response
    

class SpeechRecognizer:
    def __init__(
        self, 
        user_id: int | str, 
        data: bytes, 
        language: str = "uk-UA", 
        format="oga"
    ) -> None:
        t = datetime.now().timestamp()

        self._language = language
        self._fname = f"tempdata/{user_id}_{t}_voice.{format}"
        self._fname_wav = f"tempdata/{user_id}_{t}_voice.wav"
        self._data = data


    def __enter__(self, *args, **kwargs):
        return self
    

    def __exit__(self, *args, **kwargs):
        # видалення файлів
        delete_file(self._fname_wav)
        delete_file(self._fname)


    def save(self):
        # збереження даних у файл
        with open(self._fname, "wb") as fp:
            fp.write(self._data)

    
    def convert(self):
        # конвертація файла у формат wav за допомогою утиліти ffmpeg
        process = subprocess.run(
            ["ffmpeg", "-i", self._fname, self._fname_wav])
        

    # використовуємо цю функцію, якщо формат введеного файла є wav
    def set_to_wav(self):
        self._fname_wav = self._fname


    def recognize(self):
        recognizer = sr.Recognizer()

        # зчитування даних з файла
        with sr.AudioFile(self._fname_wav) as source:
            audio = recognizer.record(source)

            # видалення шумів і періодів без мовлення
            recognizer.adjust_for_ambient_noise(source)
        
        # розпізнавання мовлення і його конфертація 
        # через Google Speech Recognition API
        return recognizer.recognize_google(audio, language=self._language)
    

class SpeechTranslater:
    def __init__(
        self, user_id: int | str, data: str, language: str = "uk"
    ) -> None:
        t = datetime.now().timestamp()

        self._fname = f"tempdata/{user_id}_{t}_voice.mp3"
        self._language = language
        self._data = data


    def __enter__(self, *args, **kwargs):
        return self
    

    def __exit__(self, *args, **kwargs):
        # видалення даних
        delete_file(self._fname)


    def convert(self):
        # конвертація у мовлення й збередення в файл
        voice = gTTS(text=self._data, lang=self._language, slow=False)
        voice.save(self._fname)

        return self._fname
    

COMMANDS = ["голос", "текст", "ехо", "чат"]
COMMANDS_DATA = {
    "голос": (b"voice", b"answer"),
    "текст": (b"text", b"answer"),
    "ехо": (b"echo", b"chat"),
    "чат": (b"chat", b"chat")
}