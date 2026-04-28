#!/usr/bin/env ruby
# frozen_string_literal: true

# 02_llm_say_one_thing.rb -- LLM + TTS pipeline via rubyx
#
# Equivalent to pipecat's examples/getting-started/02-llm-say-one-thing.py
# Uses an LLM to generate a response, then TTS to speak it.
# Outputs the audio as a WAV file.
#
# Usage:
#   ruby examples/02_llm_say_one_thing.rb
#
# Requires: OPENAI_API_KEY and CARTESIA_API_KEY in .env or environment

require "dotenv"
require "rubyx"

Dotenv.load

puts "=== Ruby Pipecat: LLM + TTS ==="
puts "This example uses an LLM to generate text, then TTS to speak it."
puts

# Initialize Python environment
Rubyx.uv_init("pyproject.toml")

python_dir = File.expand_path("../python", __dir__)
Rubyx.eval("import sys; sys.path.insert(0, path)", path: python_dir)

ctx = Rubyx.context

# Set up the LLM + TTS pipeline
ctx.eval(<<~PYTHON, openai_key: ENV["OPENAI_API_KEY"], cartesia_key: ENV["CARTESIA_API_KEY"])
  import asyncio

  from pipecat.services.openai.llm import OpenAILLMService
  from pipecat.services.cartesia.tts import CartesiaTTSService
  from pipecat.pipeline.pipeline import Pipeline
  from pipecat.pipeline.runner import PipelineRunner
  from pipecat.pipeline.task import PipelineParams, PipelineTask
  from pipecat.processors.frame_processor import FrameProcessor, FrameDirection
  from pipecat.processors.aggregators.llm_context import LLMContext
  from pipecat.frames.frames import (
      LLMContextFrame,
      EndFrame,
      OutputAudioRawFrame,
      TextFrame,
  )

  llm = OpenAILLMService(
      api_key=openai_key,
      settings=OpenAILLMService.Settings(
          system_instruction="You are a witty assistant. Keep responses under 2 sentences.",
      ),
  )

  tts = CartesiaTTSService(
      api_key=cartesia_key,
      settings=CartesiaTTSService.Settings(
          voice="71a7ad14-091c-4e8e-a314-022ece01c121",
      ),
  )

  class AudioAndTextCollector(FrameProcessor):
      def __init__(self):
          super().__init__()
          self.audio_chunks = []
          self.text_chunks = []

      async def process_frame(self, frame, direction):
          await super().process_frame(frame, direction)
          if isinstance(frame, OutputAudioRawFrame):
              self.audio_chunks.append(bytes(frame.audio))
          elif isinstance(frame, TextFrame):
              self.text_chunks.append(frame.text)
          await self.push_frame(frame, direction)

  async def llm_say(prompt):
      collector = AudioAndTextCollector()
      pipeline = Pipeline([llm, tts, collector])
      task = PipelineTask(pipeline)

      context = LLMContext()
      context.add_message({"role": "user", "content": prompt})
      await task.queue_frames([LLMContextFrame(context), EndFrame()])

      runner = PipelineRunner(handle_sigint=False)
      await runner.run(task)

      text = "".join(collector.text_chunks)
      audio = b"".join(collector.audio_chunks)
      return text, audio
PYTHON

prompt = "Tell me something interesting about Ruby programming."
puts "Prompt: #{prompt}"
puts "Generating response..."

result = ctx.await("await llm_say(prompt)", prompt: prompt)

# result is a Python tuple (text, audio_bytes)
text = result[0].to_ruby
audio_bytes = result[1].to_ruby

puts
puts "LLM response: #{text}"
puts "Audio: #{audio_bytes.bytesize} bytes (24kHz, 16-bit PCM)"

# Write WAV
output_path = File.expand_path("../output_llm.wav", __dir__)
sample_rate = 24_000
bits_per_sample = 16
num_channels = 1
byte_rate = sample_rate * num_channels * (bits_per_sample / 8)
block_align = num_channels * (bits_per_sample / 8)
data_size = audio_bytes.bytesize

File.open(output_path, "wb") do |f|
  f.write("RIFF")
  f.write([36 + data_size].pack("V"))
  f.write("WAVE")
  f.write("fmt ")
  f.write([16].pack("V"))
  f.write([1].pack("v"))
  f.write([num_channels].pack("v"))
  f.write([sample_rate].pack("V"))
  f.write([byte_rate].pack("V"))
  f.write([block_align].pack("v"))
  f.write([bits_per_sample].pack("v"))
  f.write("data")
  f.write([data_size].pack("V"))
  f.write(audio_bytes)
end

puts "Wrote: #{output_path}"
puts "Done!"
