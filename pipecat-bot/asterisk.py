#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Asterisk Media Streams serializer for Pipecat."""

from aiohttp import WSMsgType, web

from pipecat.frames.frames import (
    AudioRawFrame,
    CancelFrame,
    Frame,
    InputAudioRawFrame,
    InputTextRawFrame,
    InputTransportMessageFrame,
    TextFrame,
)
from pipecat.serializers.base_serializer import FrameSerializer, FrameSerializerType


class AsteriskSerializer(FrameSerializer):
    """Serializer for Asterisk's chan_websocket using slin16 codec.

    Handles bidirectional conversion between Asterisk's slin16 audio format
    and Pipecat's audio frames. Slin16 is signed linear 16-bit PCM audio.
    """

    def __init__(self, sample_rate: int = 16000):
        """Initialize the Asterisk slin16 serializer.

        Args:
            sample_rate: Audio sample rate in Hz. Default is 16000 Hz (16 kHz)
                        which is the standard rate for slin16 in Asterisk.
        """
        super().__init__()
        self.sample_rate = sample_rate

    def type(self) -> str:
        """Return the serializer type.

        Returns:
            str: FrameSerializerType.BINARY indicating binary data handling
        """
        return FrameSerializerType.BINARY

    async def deserialize(self, msg: web.WebSocketResponse) -> Frame | None:
        """Convert incoming Asterisk WebSocket messages to Pipecat frames.

        Handles two types of messages:
        - BINARY: Raw slin16 audio data converted to InputAudioRawFrame
        - TEXT: Control messages from chan_websocket (MEDIA_START, STOP_MEDIA_BUFFERING, HANGUP)

        Args:
            msg: WebSocket message received from Asterisk

        Returns:
            Frame | None: Appropriate Pipecat frame or None if conversion fails
        """
        try:
            if msg.type == WSMsgType.BINARY:
                # Raw audio bytes in slin16 format (16-bit PCM, no conversion needed)
                audio_data = msg.data

                # Slin16 is already 16-bit PCM, return directly as InputAudioRawFrame
                return InputAudioRawFrame(
                    audio=audio_data, sample_rate=self.sample_rate, num_channels=1
                )

            elif msg.type == WSMsgType.TEXT:
                # Handle chan_websocket control messages
                if msg.data.startswith("MEDIA_START"):
                    return InputTransportMessageFrame(message="MEDIA_START")
                elif msg.data.startswith("STOP_MEDIA_BUFFERING"):
                    print(f"Asterisk STOP_MEDIA_BUFFERING: {msg.data}")
                    return InputTransportMessageFrame(message="STOP_MEDIA_BUFFERING")
                elif msg.data.startswith("HANGUP"):
                    print(f"Asterisk HANGUP: {msg.data}")
                    return InputTransportMessageFrame(message="HANGUP")
            else:
                print(f"Deserialize - Unexpected message type: {type(msg.data)} // {msg.data}")
                return None

        except Exception as e:
            print(f"Error deserializing Asterisk slin16 audio: {e}")
            import traceback

            traceback.print_exc()
            return None

    async def serialize(self, frame: Frame) -> bytes | None:
        """Convert Pipecat frames to slin16 format for Asterisk.

        Converts AudioRawFrame to raw slin16 bytes for transmission to Asterisk.
        Since slin16 is already 16-bit PCM, no conversion is necessary.

        Args:
            frame: Pipecat frame to serialize

        Returns:
            bytes | None: Raw audio bytes in slin16 format, or None if frame
                         is not serializable (e.g., CancelFrame) or unexpected type
        """
        if isinstance(frame, AudioRawFrame):
            # Slin16 is raw 16-bit PCM, return audio data as-is
            return frame.audio
        elif isinstance(frame, CancelFrame):
            # CancelFrame should not be serialized to audio
            return None
        else:
            print(f"Serialize - Unexpected frame type: {type(frame)}")
            return None
