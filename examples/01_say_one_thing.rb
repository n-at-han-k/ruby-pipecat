#!/usr/bin/env ruby
# frozen_string_literal: true

# 01_say_one_thing.rb -- Minimal pipecat example via rubyx
#
# Equivalent to pipecat's examples/getting-started/01-say-one-thing.py
# Uses Rubyx to run a pipecat TTS pipeline that says one sentence
# and outputs the audio to a WAV file.
#
# Usage:
#   ruby examples/01_say_one_thing.rb
#
# Requires: CARTESIA_API_KEY in .env or environment

require "dotenv"
require "rubyx"

Dotenv.load

puts "=== Ruby Pipecat: Say One Thing ==="
puts "This example uses Rubyx to call pipecat's TTS and generate a WAV file."
puts

# Initialize Python environment with pipecat deps
Rubyx.uv_init("pyproject.toml")

# Add our python/ directory to sys.path
python_dir = File.expand_path("../python", __dir__)
Rubyx.eval("import sys; sys.path.insert(0, path)", path: python_dir)

# Verify pipecat is available
version = Rubyx.eval("import pipecat; pipecat.__version__").to_ruby
puts "Pipecat version: #{version}"

# Create a persistent context for this pipeline
ctx = Rubyx.context

# Set up the pipeline in Python
ctx.eval(<<~PYTHON, api_key: ENV["CARTESIA_API_KEY"])
  import asyncio
  import wave
  import io

  from pipecat.services.cartesia.tts import CartesiaTTSService
  from pipecat.frames.frames import TTSSpeakFrame, EndFrame, OutputAudioRawFrame

  tts = CartesiaTTSService(
      api_key=api_key,
      settings=CartesiaTTSService.Settings(
          voice="71a7ad14-091c-4e8e-a314-022ece01c121",
      ),
  )

  audio_chunks = []

  async def say_one_thing(text):
      """Generate TTS audio for the given text."""
      # Use the TTS service directly to generate audio
      from pipecat.pipeline.pipeline import Pipeline
      from pipecat.pipeline.runner import PipelineRunner
      from pipecat.pipeline.task import PipelineParams, PipelineTask
      from pipecat.processors.frame_processor import FrameProcessor, FrameDirection
      from pipecat.frames.frames import StartFrame

      class AudioCollector(FrameProcessor):
          def __init__(self):
              super().__init__()
              self.chunks = []

          async def process_frame(self, frame, direction):
              await super().process_frame(frame, direction)
              if isinstance(frame, OutputAudioRawFrame):
                  self.chunks.append(bytes(frame.audio))
              await self.push_frame(frame, direction)

      collector = AudioCollector()
      pipeline = Pipeline([tts, collector])
      task = PipelineTask(pipeline)

      await task.queue_frames([TTSSpeakFrame(text), EndFrame()])

      runner = PipelineRunner(handle_sigint=False)
      await runner.run(task)

      return b"".join(collector.chunks)
PYTHON

puts "Generating speech: 'Hello from Ruby Pipecat! I am running inside a Python"
puts "pipecat pipeline, called from Ruby via the Rubyx bridge.'"
puts

# Run the TTS pipeline asynchronously
audio_bytes = ctx.await(<<~PYTHON)
  await say_one_thing(
      "Hello from Ruby Pipecat! I am running inside a Python pipecat pipeline, "
      "called from Ruby via the Rubyx bridge. Pretty cool, right?"
  )
PYTHON

# Convert the RubyxObject to Ruby bytes
raw_audio = audio_bytes.to_ruby

puts "Generated #{raw_audio.bytesize} bytes of raw PCM audio (24kHz, 16-bit, mono)"

# Write to WAV file
output_path = File.expand_path("../output.wav", __dir__)

# Build WAV header + data manually
sample_rate = 24_000
bits_per_sample = 16
num_channels = 1
byte_rate = sample_rate * num_channels * (bits_per_sample / 8)
block_align = num_channels * (bits_per_sample / 8)
data_size = raw_audio.bytesize

File.open(output_path, "wb") do |f|
  # RIFF header
  f.write("RIFF")
  f.write([36 + data_size].pack("V"))  # file size - 8
  f.write("WAVE")

  # fmt chunk
  f.write("fmt ")
  f.write([16].pack("V"))              # chunk size
  f.write([1].pack("v"))               # PCM format
  f.write([num_channels].pack("v"))
  f.write([sample_rate].pack("V"))
  f.write([byte_rate].pack("V"))
  f.write([block_align].pack("v"))
  f.write([bits_per_sample].pack("v"))

  # data chunk
  f.write("data")
  f.write([data_size].pack("V"))
  f.write(raw_audio)
end

puts "Wrote WAV file: #{output_path}"
puts "Play it with: aplay #{output_path}"
puts
puts "Done!"
