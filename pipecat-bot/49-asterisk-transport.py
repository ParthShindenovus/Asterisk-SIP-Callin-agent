#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

import asyncio
import os
import sys

import aiohttp
from dotenv import load_dotenv
from loguru import logger

from pipecat.audio.turn.smart_turn.base_smart_turn import SmartTurnParams
from pipecat.audio.turn.smart_turn.local_smart_turn_v3 import LocalSmartTurnAnalyzerV3
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import LLMRunFrame, TTSSpeakFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.serializers.asterisk import AsteriskSerializer
from pipecat.services.ollama.llm import OLLamaLLMService
from pipecat.services.piper.tts import PiperTTSService
from pipecat.transports.asterisk.transport import AsteriskTransport, AsteriskTransportParams
from pipecat.transports.asterisk.utils import (
    parse_asterisk_json_message_start,
    parse_asterisk_message_start,
)
from pipecat.utils.text.pattern_pair_aggregator import PatternMatch, PatternPairAggregator

load_dotenv(override=True)

# Work in progress to add our own STT service
from uhlive_stt import UhliveSTTService

logger.remove(0)
logger.add(sys.stderr, level="DEBUG")


async def run_bot(transport):
    async with aiohttp.ClientSession() as session:
        stt = UhliveSTTService(
            sample_rate=16000,  # force 16, because asterisk is configured with slin16 !
            audio_codec="linear",
            params=UhliveSTTService.InputParams(
                base_url=os.getenv("UHLIVE_API_URL"),
                user_id=os.getenv("UHLIVE_API_CLIENT"),
                user_pwd=os.getenv("UHLIVE_API_SECRET"),
                auth_server=os.getenv("UHLIVE_AUTH_SERVER"),
                auth_realm=os.getenv("UHLIVE_AUTH_REALM"),
                language="fr",
                conversation_id="my_conversation",
                interim_results=True,
                rescoring=True,
            ),
        )

        pattern_aggregator = PatternPairAggregator()
        pattern_aggregator.add_pattern_pair(
            pattern_id="think_tag",
            start_pattern="<think>",
            end_pattern="</think>",
            remove_match=True,
        )

        tts = PiperTTSService(
            base_url=os.getenv("PIPER_BASE_URL"),
            aiohttp_session=session,
            sample_rate=22050,
            text_aggregator=pattern_aggregator,
        )

        llm = OLLamaLLMService(model="qwen3:8b", base_url=os.getenv("OLLAMA_BASE_URL"))

        messages = [
            {
                "role": "system",
                "content": "You are a helpful LLM in a WebRTC call. Your goal is to demonstrate your capabilities in a succinct way. Your output will be spoken aloud, so avoid special characters that can't easily be spoken, such as emojis or bullet points. Respond to what the user said in a creative and helpful way.",
            },
        ]

        context = LLMContext(messages)
        context_aggregator = LLMContextAggregatorPair(context)

        pipeline = Pipeline(
            [
                transport.input(),  # Transport user input
                stt,  # STT
                context_aggregator.user(),  # User responses
                llm,  # LLM
                tts,  # TTS
                transport.output(),  # Transport bot output
                context_aggregator.assistant(),  # Assistant spoken responses
            ]
        )

        task = PipelineTask(
            pipeline,
            params=PipelineParams(
                audio_in_sample_rate=16000,
                audio_out_sample_rate=16000,
                enable_metrics=True,
                enable_usage_metrics=True,
            ),
        )

        @transport.event_handler("on_client_connected")
        async def on_client_connected(transport, participant):
            logger.info(f"Client connected")
            await task.queue_frame(
                TTSSpeakFrame("Bonjour, comment puis-je vous aider aujourd'hui ?")
            )
            # Kick off the conversation.
            messages.append(
                {
                    "role": "system",
                    "content": "Start by greeting the user and ask how you can help.",
                }
            )
            await task.queue_frames([LLMRunFrame()])

        @transport.event_handler("on_client_disconnected")
        async def on_client_disconnected(transport, participant):
            logger.info(f"Client disconnected")
            await task.cancel()

        runner = PipelineRunner()

        await runner.run(task)


routes = aiohttp.web.RouteTableDef()


@routes.get("/media")
async def stream(request):
    ws = aiohttp.web.WebSocketResponse(
        heartbeat=15,  # More frequent heartbeats for deployed environments
        compress=False,  # do not compress audio
        max_msg_size=0,  # no limit for audio frames
        timeout=30,  # Add explicit timeout
    )
    await ws.prepare(request)
    logger.info(f"WebSocket prepared, waiting for initial message...")
    # This is the initial metadata from Asterisk chan_websocket
    initial_message = await ws.receive()
    if initial_message.type == aiohttp.WSMsgType.TEXT:
        logger.debug(f"Asterisk initial_message: {initial_message}")

        parse_text_media_start = parse_asterisk_json_message_start(initial_message)
        if not parse_text_media_start:
            logger.debug(f"MEDIA_START is not a json format, try to extract plain text")
            parse_text_media_start = parse_asterisk_message_start(initial_message)

    asterisk_sample_rate = (
        16000 if parse_text_media_start["format"] in ("slin16", "sln16") else 8000
    )

    transport = AsteriskTransport(
        websocket=ws,
        params=AsteriskTransportParams(
            audio_in_enabled=True,
            audio_in_sample_rate=asterisk_sample_rate,
            audio_out_enabled=True,
            audio_out_sample_rate=asterisk_sample_rate,
            add_wav_header=False,
            vad_analyzer=SileroVADAnalyzer(
                sample_rate=16000,
                params=VADParams(confidence=0.7, stop_secs=0.8, start_secs=0.2, min_volume=0.6),
            ),
            turn_analyzer=LocalSmartTurnAnalyzerV3(
                sample_rate=16000,
                params=SmartTurnParams(stop_secs=1.5, pre_speech_ms=0.0, max_duration_secs=8.0),
            ),
            serializer=AsteriskSerializer(sample_rate=asterisk_sample_rate),
            session_timeout=60 * 3,
        ),
    )

    logger.info(f"Starting bot with transport...")

    await run_bot(transport)

    return ws


app = aiohttp.web.Application()
app.add_routes(routes)

if __name__ == "__main__":
    aiohttp.web.run_app(app, port=7860)
