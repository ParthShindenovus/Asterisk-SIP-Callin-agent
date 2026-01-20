#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Utility functions for the Asterisk Transport.

This module contains helper functions, primarily for parsing non-standard
protocol messages sent by Asterisk (e.g., MEDIA_START).
"""

import json


def parse_asterisk_message_start(message: str) -> dict:
    """Parse asterisk MEDIA_START (plain text).

    Example:
    MEDIA_START connection_id:media_connection_pipecat channel:WebSocket/... format:slin16

    Return:
    {
        "type": "MEDIA_START",
        "connection_id": "media_connection_pipecat",
        "channel": "WebSocket/...",
        "format": "slin16",
        "optimal_frame_size": "640",
        "ptime": "20"
    }
    """
    try:
        parts = message.data.split()

        result = {"type": parts[0]}

        # parse key:value
        for part in parts[1:]:
            if ":" in part:
                key, value = part.split(":", 1)
                result[key] = value

        return result
    except:
        return None


def parse_asterisk_json_message_start(message) -> dict:
    """Parse asterisk MEDIA_START (json).

    Return:
    {
        "type": "MEDIA_START",
        "connection_id": "media_connection_pipecat_fastapi",
        "channel": "WebSocket/...",
        "format": "slin16",
        "optimal_frame_size": 640,
        "ptime": 20
    }
    """
    try:
        # Parse JSON from message.data
        data = json.loads(message.data)

        result = {"type": data.pop("event"), **data}

        return result
    except:
        return None
