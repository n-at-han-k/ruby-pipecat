"""
Custom pipecat transport that uses asyncio.Queues for I/O.

This allows a Ruby Falcon server (via rubyx) to push audio into a pipecat
pipeline and pull audio back out, using asyncio.Queues as the bridge between
the Ruby and Python worlds.

Architecture:
  Browser <--WebSocket--> Falcon (Ruby) <--asyncio.Queue--> Pipecat (Python)

The Ruby side pushes raw PCM audio bytes into input_queue and reads output
audio bytes from output_queue. This module provides:

  1. QueueTransport - a pipecat BaseTransport using asyncio.Queues
  2. run_pipeline()  - wires up STT -> LLM -> TTS and runs the pipeline
  3. output_generator() - async generator for Ruby's nb_stream consumption
"""

import asyncio
import json
import os
import time
import traceback

from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    InputAudioRawFrame,
    OutputAudioRawFrame,
    StartFrame,
    Frame,
    LLMRunFrame,
    TextFrame,
    TranscriptionFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.transports.base_input import BaseInputTransport
from pipecat.transports.base_output import BaseOutputTransport
from pipecat.transports.base_transport import BaseTransport, TransportParams


# ---------------------------------------------------------------------------
# Queue-based Input Transport
# ---------------------------------------------------------------------------


class QueueInputTransport(BaseInputTransport):
    """Reads audio from an asyncio.Queue and pushes it into the pipeline."""

    def __init__(self, input_queue, params, **kwargs):
        super().__init__(params, **kwargs)
        self._input_queue = input_queue
        self._receive_task = None

    async def start(self, frame: StartFrame):
        await super().start(frame)
        self._receive_task = self.create_task(self._receive_audio())
        await self.set_transport_ready(frame)

    async def stop(self, frame: EndFrame):
        await super().stop(frame)
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None

    async def cancel(self, frame: CancelFrame):
        await super().cancel(frame)
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None

    async def _receive_audio(self):
        """Pull audio bytes from the input queue and push into pipeline."""
        while True:
            try:
                data = await self._input_queue.get()

                # Sentinel: None means shutdown
                if data is None:
                    break

                # Ensure we have bytes
                if isinstance(data, str):
                    data = data.encode("latin-1")

                frame = InputAudioRawFrame(
                    audio=data,
                    sample_rate=self._sample_rate,
                    num_channels=1,
                )
                await self.push_audio_frame(frame)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"[QueueInputTransport] Error receiving audio: {e}")
                traceback.print_exc()
                break


# ---------------------------------------------------------------------------
# Queue-based Output Transport
# ---------------------------------------------------------------------------


class QueueOutputTransport(BaseOutputTransport):
    """Writes audio to an asyncio.Queue for external consumption."""

    def __init__(self, output_queue, params, **kwargs):
        super().__init__(params, **kwargs)
        self._output_queue = output_queue
        self._send_interval = 0
        self._next_send_time = 0

    async def start(self, frame: StartFrame):
        await super().start(frame)
        self._send_interval = (self.audio_chunk_size / self.sample_rate) / 2
        await self.set_transport_ready(frame)

    async def stop(self, frame: EndFrame):
        await super().stop(frame)
        # Signal end of output
        try:
            await self._output_queue.put(None)
        except Exception:
            pass

    async def write_audio_frame(self, frame: OutputAudioRawFrame) -> bool:
        """Put audio bytes onto the output queue."""
        try:
            await self._output_queue.put(bytes(frame.audio))
        except Exception as e:
            print(f"[QueueOutputTransport] Error sending audio: {e}")
            return False

        # Simulate audio playback timing to pace output
        current_time = time.monotonic()
        sleep_duration = max(0, self._next_send_time - current_time)
        await asyncio.sleep(sleep_duration)
        if sleep_duration == 0:
            self._next_send_time = time.monotonic() + self._send_interval
        else:
            self._next_send_time += self._send_interval

        return True


# ---------------------------------------------------------------------------
# Text Event Forwarder -- sends transcription/LLM text to Ruby as JSON
# ---------------------------------------------------------------------------


class TextEventForwarder(FrameProcessor):
    """Captures text frames and sends JSON events to an output queue.

    This sits in the pipeline and forwards text events (transcriptions,
    LLM responses) as JSON messages so the Ruby side can display them
    in the browser client.
    """

    def __init__(self, event_queue, **kwargs):
        super().__init__(**kwargs)
        self._event_queue = event_queue

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        # Forward transcription events
        if isinstance(frame, TranscriptionFrame):
            event = json.dumps(
                {
                    "type": "transcription",
                    "text": frame.text,
                    "user_id": getattr(frame, "user_id", None),
                }
            )
            try:
                self._event_queue.put_nowait(event)
            except asyncio.QueueFull:
                pass

        # Always pass the frame through
        await self.push_frame(frame, direction)


# ---------------------------------------------------------------------------
# Queue Transport Coordinator
# ---------------------------------------------------------------------------


class QueueTransport(BaseTransport):
    """Coordinates the queue-based input and output transports."""

    def __init__(self, input_queue, output_queue, params, **kwargs):
        super().__init__(**kwargs)
        self._input_queue = input_queue
        self._output_queue = output_queue
        self._params = params
        self._input_transport = None
        self._output_transport = None

        self._register_event_handler("on_client_connected")
        self._register_event_handler("on_client_disconnected")

    def input(self):
        if not self._input_transport:
            self._input_transport = QueueInputTransport(
                self._input_queue, self._params, name="QueueInput"
            )
        return self._input_transport

    def output(self):
        if not self._output_transport:
            self._output_transport = QueueOutputTransport(
                self._output_queue, self._params, name="QueueOutput"
            )
        return self._output_transport


# ---------------------------------------------------------------------------
# Pipeline factory and runner
# ---------------------------------------------------------------------------


async def run_pipeline(input_queue, output_queue, config):
    """
    Create and run a pipecat voice agent pipeline.

    Args:
        input_queue: asyncio.Queue for incoming audio (from Ruby/Falcon)
        output_queue: asyncio.Queue for outgoing audio (to Ruby/Falcon)
        config: dict with keys: openai_api_key, deepgram_api_key, cartesia_api_key,
                system_prompt (optional), event_queue (optional)
    """
    from pipecat.services.openai.llm import OpenAILLMService
    from pipecat.services.deepgram.stt import DeepgramSTTService
    from pipecat.services.cartesia.tts import CartesiaTTSService

    params = TransportParams(
        audio_in_enabled=True,
        audio_out_enabled=True,
    )

    transport = QueueTransport(input_queue, output_queue, params)

    stt = DeepgramSTTService(api_key=config["deepgram_api_key"])

    system_prompt = config.get(
        "system_prompt",
        "You are a helpful voice assistant running on a Ruby server with "
        "Falcon and Pipecat. Keep your responses concise and conversational. "
        "You are friendly and enthusiastic.",
    )

    llm = OpenAILLMService(
        api_key=config["openai_api_key"],
        settings=OpenAILLMService.Settings(
            system_instruction=system_prompt,
        ),
    )

    tts = CartesiaTTSService(
        api_key=config["cartesia_api_key"],
        settings=CartesiaTTSService.Settings(
            voice="71a7ad14-091c-4e8e-a314-022ece01c121",  # British Reading Lady
        ),
    )

    # Import context aggregators
    from pipecat.processors.aggregators.llm_context import LLMContext
    from pipecat.processors.aggregators.llm_response_universal import (
        LLMContextAggregatorPair,
        LLMUserAggregatorParams,
    )

    context = LLMContext()

    # Build user aggregator params -- optionally with VAD
    user_agg_params = LLMUserAggregatorParams()

    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=user_agg_params,
    )

    # Build the pipeline processors list
    processors = [
        transport.input(),  # Queue -> pipeline (audio in)
        stt,  # Speech-to-text
        user_aggregator,  # Aggregate user speech into LLM context
        llm,  # LLM generates response
        tts,  # Text-to-speech
        transport.output(),  # Pipeline -> Queue (audio out)
        assistant_aggregator,  # Track assistant responses in context
    ]

    pipeline = Pipeline(processors)

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    # Add initial system message and trigger LLM greeting
    context.add_message(
        {
            "role": "developer",
            "content": "Please introduce yourself briefly to the user.",
        }
    )
    await task.queue_frames([LLMRunFrame()])

    runner = PipelineRunner(handle_sigint=False)

    print("[falcon_transport] Pipeline starting...")
    try:
        await runner.run(task)
    except Exception as e:
        print(f"[falcon_transport] Pipeline error: {e}")
        traceback.print_exc()
    finally:
        # Signal end of output
        try:
            await output_queue.put(None)
        except Exception:
            pass
        print("[falcon_transport] Pipeline stopped.")


async def output_generator(output_queue):
    """
    Async generator that yields audio chunks from the output queue.
    Used by Ruby via Rubyx.nb_stream() to pull audio back.
    """
    while True:
        chunk = await output_queue.get()
        if chunk is None:
            break
        yield chunk
