# frozen_string_literal: true

require 'aws-sdk-sqs'
require 'concurrent'

module Aws
  module ActiveJob
    module SQS
      # Shutdown coordination shared by the poller and signal handlers.
      module PollerShutdown
        private

        def initialize_shutdown_state
          @shutdown_requested = Concurrent::AtomicBoolean.new(false)
          @shutdown_deadline = Concurrent::AtomicReference.new(nil)
        end

        def install_signal_handlers(shutdown_timeout)
          Signal.trap('INT') { request_shutdown(shutdown_timeout) }
          Signal.trap('TERM') { request_shutdown(shutdown_timeout) }
        end

        def shutdown_if_requested
          return unless shutdown_requested?

          @logger.info 'Process Interrupted or killed - attempting to shutdown cleanly.'
          shutdown(remaining_shutdown_timeout)
        end

        def request_shutdown(shutdown_timeout)
          return unless @shutdown_requested.make_true

          @shutdown_deadline.value = build_shutdown_deadline(shutdown_timeout)
        end

        def shutdown_requested?
          @shutdown_requested.true?
        end

        def shutdown_deadline
          @shutdown_deadline.value
        end

        def build_shutdown_deadline(shutdown_timeout)
          return nil unless shutdown_timeout

          monotonic_now + shutdown_timeout
        end

        def remaining_shutdown_timeout
          remaining_timeout_from(shutdown_deadline)
        end

        def remaining_timeout_from(deadline)
          return nil unless deadline

          [deadline - monotonic_now, 0].max
        end

        def shutdown_timed_out?
          deadline = shutdown_deadline
          deadline && monotonic_now >= deadline
        end

        def monotonic_now
          Process.clock_gettime(Process::CLOCK_MONOTONIC)
        end
      end

      # CLI runner for polling for SQS ActiveJobs
      # Use `aws_active_job_sqs --help` for detailed usage
      class Poller
        include PollerShutdown

        class Interrupt < StandardError; end

        def initialize(options = {})
          @queues = options.delete(:queues)
          @options = options
          initialize_shutdown_state
        end

        def run
          init_config
          config = Aws::ActiveJob::SQS.config
          install_signal_handlers(config.shutdown_timeout)
          @executor = build_executor(config)
          poll
        rescue Interrupt
          request_shutdown(config.shutdown_timeout)
          shutdown_if_requested
          exit
        else
          shutdown_if_requested
        end

        private

        def init_config
          Aws::ActiveJob::SQS.configure do |cfg|
            @options.each_pair do |key, value|
              cfg.send(:"#{key}=", value) if cfg.respond_to?(:"#{key}=")
            end
          end

          config = Aws::ActiveJob::SQS.config
          @logger = config.logger || ActiveSupport::Logger.new($stdout)
          @logger.info("Starting Poller with config=#{config.to_h}")
        end

        def build_executor(config)
          Executor.new(
            max_threads: config.threads,
            logger: @logger,
            max_queue: config.backpressure,
            error_handler: config.poller_error_handler
          )
        end

        def shutdown(timeout)
          @executor.shutdown(timeout)
        end

        def poll
          config = Aws::ActiveJob::SQS.config
          if @queues && !@queues.empty?
            if @queues.size == 1
              poll_foreground(@queues.first)
            else
              poll_background(@queues)
            end
          else
            @logger.info("No queues specified - polling on all configured queues: #{config.queues.keys}")
            poll_background(config.queues.keys)
          end
        end

        def poll_foreground(queue)
          config = Aws::ActiveJob::SQS.config
          validate_config(queue)
          queue_url = config.url_for(queue)
          options = poller_options(queue, queue_url)
          @logger.info "Foreground Polling on: #{queue} => #{queue_url} with options=#{options}"
          poll_queue(options, queue_url)
        end

        def poll_background(queues)
          config = Aws::ActiveJob::SQS.config
          queues.each { |queue| validate_config(queue) }
          poller_threads = queues.map do |queue|
            Thread.new do
              queue_url = config.url_for(queue)
              options = poller_options(queue, queue_url)
              @logger.info "Background Polling on: #{queue} => #{queue_url} with options=#{options}"
              poll_queue(options, queue_url)
            end
          end
          poller_threads.each(&:join)
        end

        def validate_config(queue)
          return if Aws::ActiveJob::SQS.config.queues[queue]&.fetch(:url, nil)

          raise ArgumentError, "No URL configured for queue #{queue}"
        end

        def poller_options(queue, queue_url = Aws::ActiveJob::SQS.config.url_for(queue))
          config = Aws::ActiveJob::SQS.config
          options = {
            skip_delete: true,
            max_number_of_messages: config.max_messages_for(queue),
            visibility_timeout: config.visibility_timeout_for(queue)
          }

          options[:max_number_of_messages] = 1 if Aws::ActiveJob::SQS.fifo?(queue_url)
          options
        end

        def poll_queue(poller_options, queue_url)
          poller = Aws::SQS::QueuePoller.new(
            queue_url,
            client: Aws::ActiveJob::SQS.config.client
          )
          single_message = poller_options[:max_number_of_messages] == 1
          poller.poll(poller_options.merge(before_request: method(:before_request))) do |msgs|
            msgs = [msgs] if single_message
            execute_messages(msgs, queue_url)
          end
        end

        def before_request(_stats)
          throw :stop_polling if shutdown_requested?
        end

        def execute_messages(msgs, queue_url)
          @logger.info "Processing batch of #{msgs.length} messages"
          msgs.each_with_index do |msg, index|
            next if execute_message(msg, queue_url)

            log_messages_left_unposted(msgs.length - index)
            break
          end
        end

        def execute_message(msg, queue_url)
          return false if shutdown_timed_out?

          sqs_message = Aws::SQS::Message.new(
            queue_url: queue_url,
            receipt_handle: msg.receipt_handle,
            data: msg,
            client: Aws::ActiveJob::SQS.config.client
          )
          @executor.execute(sqs_message, deadline: shutdown_deadline)
        end

        def log_messages_left_unposted(count)
          @logger.info(
            "Shutdown timeout reached before posting #{count} message(s) " \
            'from the current batch to the executor. They will remain on the queue.'
          )
        end
      end
    end
  end
end
