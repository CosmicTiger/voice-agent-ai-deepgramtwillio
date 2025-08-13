import asyncio
import base64
import json
import os

import websockets
from dotenv import load_dotenv

from pharmacy_functions import FUNCTION_MAP

load_dotenv()


def sts_connect():
    api_key = os.getenv("DEEPGRAM_API_KEY")
    if not api_key:
        raise Exception("DEEPGRAM_API_KEY not found")

    sts_ws = websockets.connect(
        "wss://agent.deepgram.com/v1/agent/converse",
        subprotocols=["token", api_key],
    )

    return sts_ws


def load_config():
    with open("config.json", "r") as f:
        return json.load(f)


async def handle_barge_in(decoded, twilio_ws, streamsid):
    """
    handle_barge_in Interrupts the model for answering towards the client when the client is speaking at the time.

    _extended_summary_

    :param decoded: _description_
    :type decoded: _type_
    :param twilio_ws: _description_
    :type twilio_ws: _type_
    :param streamsid: _description_
    :type streamsid: _type_
    """
    if decoded["type"] == "UserStartedSpeaking":
        clear_message = {"event": "clear", "streamSid": streamsid}

        await twilio_ws.send(json.dumps(clear_message))


def execute_function_call(function_name, arguments):
    """
    execute_function_call Executes a function from the FUNCTION_MAP with the given arguments.

    _extended_summary_

    :param function_name: _description_
    :type function_name: _type_
    :param arguments: _description_
    :type arguments: _type_
    :return: _description_
    :rtype: _type_
    """
    result = None
    if function_name in FUNCTION_MAP:
        function = FUNCTION_MAP[function_name]
        result = function(
            **arguments
        )  # As if we are doing spreading of arguments to pass out everything received from it.
        print(f"Function call result: {result}")
    else:
        result = {"error": f"Unknown function: {function_name}"}
        print(f"Function call error: {result}")
    return result


def create_function_call_response(function_id, function_name, result):
    """
    create_function_call_response Provides the specific format of body for response to deepgram in order to handle the functions processes

    _extended_summary_

    :param function_id: _description_
    :type function_id: _type_
    :param function_name: _description_
    :type function_name: _type_
    :param result: _description_
    :type result: _type_
    """
    return {
        "type": "FunctionCallResponse",
        "id": function_id,
        "name": function_name,
        "content": json.dumps(result),
    }


async def handle_function_call_request(decoded, sts_ws):
    """
    handle_function_call_request my function that handles the Function Calling feature for my Agent AI

    _extended_summary_

    :param decoded: _description_
    :type decoded: _type_
    :param sts_ws: _description_
    :type sts_ws: _type_
    """
    try:
        for function_call in decoded["functions"]:
            function_name = function_call["name"]
            function_id = function_call["id"]
            arguments = json.loads(function_call["arguments"])

            print(
                f"Function call: {function_name} (ID: {function_id}), arguments: {arguments}"
            )

            result = execute_function_call(
                function_name, arguments
            )  # This is pretty much a delegate that is handled under the coverage of the async operations of parent function

            function_result = create_function_call_response(
                function_id, function_name, result
            )
            await sts_ws.send(json.dumps(function_result))
            print(f"Sent function result: {function_result}")

    except Exception as e:
        print(f"Error handling function call request: {e}")
        error_result = create_function_call_response(
            function_id if "function_id" in locals() else "unknown",
            function_name if "function_name" in locals() else "unknown",
            {"error": f"Function call failed with: {str(e)}"},
        )
        await sts_ws.send(json.dumps(error_result))
        print(f"Sent error result: {error_result}")


async def handle_text_message(decoded, twilio_ws, sts_ws, streamsid):
    await handle_barge_in(decoded, twilio_ws, streamsid)

    # handling function calling from pharmacy_functions.py
    if decoded["type"] == "FunctionCallRequest":
        await handle_function_call_request(decoded, sts_ws)


# Related to our Voice Agent
async def sts_sender(sts_ws, audio_queue):
    """
    sts_sender From our twilio_receiver this function sends to deepgram the information to process what the user is saying
    and respond to the user accordingly.

    _extended_summary_

    :param sts_ws: _description_
    :type sts_ws: _type_
    :param audio_queue: _description_
    :type audio_queue: _type_
    """
    print("sts_sender started")
    while True:
        chunk = await audio_queue.get()
        await sts_ws.send(chunk)  # Sends it to deepgram


# Related to our Voice Agent. Receives information from Deepgram
async def sts_receiver(sts_ws, twilio_ws, streamsid_queue):
    print("sts_receiver started")
    streams_id = await streamsid_queue.get()

    """
     As Deepgram could send us two types of data: Bytes or String. 
     Bytes would be referred to audio that we would like to project towards the client
     While str would be some type of event that we should handle on our own.
    """
    async for message in sts_ws:
        if type(message) is str:
            print(message)
            decoded = json.loads(message)
            await handle_text_message(decoded, twilio_ws, sts_ws, streams_id)
            continue

        raw_mulaw = message

        media_message = {
            "event": "media",
            "streamSid": streams_id,
            "media": {
                "payload": base64.b64encode(raw_mulaw).decode("ascii"),
            },
        }

        await twilio_ws.send(
            json.dumps(media_message)
        )  # Redirecting the proper information related to the audio towards the client


# Related to Twilio processes
async def twilio_receiver(twilio_ws, audio_queue, streamsid_queue):
    """
    twilio_receiver Receives the information from Twilio related to our current user

    _extended_summary_

    :param twilio_ws: _description_
    :type twilio_ws: _type_
    :param audio_queue: _description_
    :type audio_queue: _type_
    :param streamsid_queue: _description_
    :type streamsid_queue: _type_
    """
    BUFFER_SIZE = (
        20 * 160
    )  # Loads up the max size the buffer would deal bytes for the audio from twillio and adding it towards our Queue

    inbuffer = bytearray(b"")  # Buffer to hold incoming audio data

    async for message in twilio_ws:
        try:
            data = json.loads(message)
            event = data["event"]

            if event == "start":
                print("Get our streamsid")
                start = data["start"]
                streamsid = start["streamSid"]
                streamsid_queue.put_nowait(streamsid)
            elif event == "connected":
                continue
            elif event == "media":
                media = data["media"]
                chunk = base64.b64decode(media["payload"])

                if media["track"] == "inbound":
                    inbuffer.extend(chunk)
            elif event == "stop":
                break

            while len(inbuffer) >= BUFFER_SIZE:
                chunk = inbuffer[:BUFFER_SIZE]
                audio_queue.put_nowait(chunk)

                inbuffer = inbuffer[BUFFER_SIZE:]
        except Exception as e:
            print(f"Error in twilio_receiver: {e}")
            break


# Related to Twilio processes
async def twilio_handler(twilio_ws):
    """
    twilio_handler Manages the way the voice of the user is handled and computed as part of the data
    needed for deepgram to process

    _extended_summary_

    :param twilio_ws: _description_
    :type twilio_ws: _type_
    """
    audio_queue = asyncio.Queue()  # Queue to hold audio data from Twilio
    streamsid_queue = asyncio.Queue()  # Queue to hold StreamSid data from Twilio

    # Establishes a new connection to Deepgram
    async with sts_connect() as sts_ws:
        # This part establishes to deepgram what are the configurations it needs in order to work properly
        config_message = load_config()
        await sts_ws.send(json.dumps(config_message))

        # Establishes the set of list/processes that should ongoing inside the future during the connection runtime to
        # manage the call and all respective actions regarding that.
        await asyncio.wait(
            [
                asyncio.ensure_future(sts_sender(sts_ws, audio_queue)),
                asyncio.ensure_future(sts_receiver(sts_ws, twilio_ws, streamsid_queue)),
                asyncio.ensure_future(
                    twilio_receiver(twilio_ws, audio_queue, streamsid_queue)
                ),
            ]
        )

        # We close the twilio connection
        await twilio_ws.close()


async def main():
    await websockets.serve(
        twilio_handler, "localhost", 5000
    )  # Each time a new client connects to the websocket a new twilio_handler run would be trigger
    print("Started server")
    await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
