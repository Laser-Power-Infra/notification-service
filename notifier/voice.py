import edge_tts

VOICE = "hi-IN-SwaraNeural"  # Hindi, female; picked by ear on 2-Dec-26. Every voice note uses this voice.
RATE = "+0%"  # speaking speed, e.g. "-10%" is slower


async def speak(text: str) -> bytes:
    """The text as MP3 speech in VOICE (Microsoft neural voice through edge-tts: free, no key, needs internet)."""
    audio = bytearray()
    async for chunk in edge_tts.Communicate(text, VOICE, rate=RATE).stream():
        if chunk["type"] == "audio":
            audio += chunk["data"]
    if not audio:
        raise RuntimeError("the voice service returned no audio")
    return bytes(audio)
