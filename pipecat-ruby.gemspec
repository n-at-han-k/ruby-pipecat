# frozen_string_literal: true

require_relative "lib/pipecat/version"

Gem::Specification.new do |spec|
  spec.name = "pipecat-ruby"
  spec.version = Pipecat::VERSION
  spec.authors = ["ruby-pipecat contributors"]
  spec.summary = "Ruby implementation of the Pipecat real-time AI pipeline framework"
  spec.description = "A Ruby port of Pipecat (pipecat-ai) for building real-time voice and multimodal AI pipelines, using Falcon as the async Rack server and Async for concurrency."
  spec.homepage = "https://github.com/ruby-pipecat/pipecat-ruby"
  spec.license = "BSD-2-Clause"
  spec.required_ruby_version = ">= 3.1.0"

  spec.files = Dir["lib/**/*.rb", "proto/**/*.proto", "LICENSE", "README.md"]
  spec.require_paths = ["lib"]

  # Async runtime
  spec.add_dependency "async", "~> 2.0"
  spec.add_dependency "async-queue", "~> 0.5"

  # Falcon web server + WebSocket
  spec.add_dependency "falcon", "~> 0.48"
  spec.add_dependency "async-websocket", "~> 0.30"

  # Protocol Buffers
  spec.add_dependency "google-protobuf", "~> 4.0"

  # HTTP client for services
  spec.add_dependency "async-http", "~> 0.80"

  # Development
  spec.add_development_dependency "rake", "~> 13.0"
  spec.add_development_dependency "rspec", "~> 3.0"
  spec.add_development_dependency "rubocop", "~> 1.0"
end
