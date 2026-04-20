# frozen_string_literal: true

require 'aws/active_job/sqs/poller'

module Aws
  module ActiveJob
    module SQS
      describe Poller do
        let(:queue_poller) { double(Aws::SQS::QueuePoller) }
        let(:msg) { double('SQSMessage', receipt_handle: '1234') }
        let(:logger) { double }
        let(:sqs_client) { Aws::SQS::Client.new(stub_responses: true) }
        let(:executor) { double }
        let(:signal_handlers) { {} }

        before do
          allow(logger).to receive(:info)
          allow(ActiveSupport::Logger).to receive(:new).and_return(logger)
          allow(Aws::ActiveJob::SQS.config).to receive(:client).and_return(sqs_client)
          allow(Aws::ActiveJob::SQS.config).to receive(:logger).and_return(nil)
          allow(Executor).to receive(:new).and_return(executor)
          allow(Signal).to receive(:trap) do |signal, &block|
            signal_handlers[signal] = block
          end
        end

        describe '#initialize' do
          it 'initializes options' do
            poller = Poller.new(max_messages: 3, visibility_timeout: 360)
            parsed = poller.instance_variable_get(:@options)
            expect(parsed[:max_messages]).to eq 3
            expect(parsed[:visibility_timeout]).to eq 360
          end
        end

        describe '#run' do
          let(:poller) do
            Poller.new(
              queues: [:default],
              visibility_timeout: 360,
              shutdown_timeout: 42
            )
          end

          it 'merges args with loaded config' do
            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)

            expect(queue_poller).to receive(:poll).with(
              hash_including(
                skip_delete: true,
                max_number_of_messages: 2, # from test app config file
                visibility_timeout: 360, # from options
                before_request: kind_of(Method)
              )
            )

            poller.run
          end

          it 'polls the single configured queue in the main thread' do
            expect(Aws::SQS::QueuePoller).to receive(:new).with(
              'https://queue-url',
              { client: sqs_client }
            ).and_return(queue_poller)

            expect(queue_poller).to receive(:poll)
            expect(Thread).not_to receive(:new)
            poller.run
          end

          it 'runs the poller with the configured options' do
            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)

            expect(queue_poller).to receive(:poll).with(
              hash_including(
                skip_delete: true,
                max_number_of_messages: 2, # from queue config in app config file
                visibility_timeout: 360,
                before_request: kind_of(Method)
              )
            )

            poller.run
          end

          it 'sets max_number_of_messages to 1 for fifo queues' do
            allow_any_instance_of(Configuration).to receive(:url_for).and_return('https://queue-url.fifo')
            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)

            expect(queue_poller).to receive(:poll).with(
              hash_including(
                skip_delete: true,
                max_number_of_messages: 1,
                visibility_timeout: 360,
                before_request: kind_of(Method)
              )
            )

            poller.run
          end

          it 'polls for messages and executes them' do
            executor = double(Executor)
            expect(Executor).to receive(:new).and_return(executor)
            allow(executor).to receive(:execute).and_return(true)

            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)
            expect(queue_poller).to receive(:poll) { |&block| block.call([msg, msg]) }

            poller.run

            expect(executor).to have_received(:execute).twice.with(instance_of(Aws::SQS::Message), deadline: nil)
          end

          it 'continues posting the current batch after shutdown is requested' do
            allow(poller).to receive(:monotonic_now).and_return(100.0, 101.0, 102.0)
            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)

            execute_count = 0
            expect(executor).to receive(:execute).twice do |_message, deadline:|
              execute_count += 1
              signal_handlers.fetch('TERM').call if execute_count == 1

              expected_deadline = execute_count == 1 ? nil : 142.0
              expect(deadline).to eq(expected_deadline)
              true
            end
            expect(queue_poller).to receive(:poll) { |_options, &block| block.call([msg, msg]) }
            expect(executor).to receive(:shutdown).with(40.0)

            poller.run
          end

          it 'stops polling before the next request after shutdown is requested' do
            allow(poller).to receive(:monotonic_now).and_return(100.0, 101.0)
            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)

            expect(queue_poller).to receive(:poll) do |options|
              signal_handlers.fetch('TERM').call

              result = catch(:stop_polling) do
                options.fetch(:before_request).call(double('stats'))
                :continued
              end

              expect(result).to be_nil
            end
            expect(executor).to receive(:shutdown).with(41.0)

            poller.run
          end

          it 'stops posting the current batch when the shutdown timeout is exhausted' do
            timed_poller = Poller.new(
              queues: [:default],
              visibility_timeout: 360,
              shutdown_timeout: 0.5
            )
            allow(timed_poller).to receive(:monotonic_now).and_return(100.0, 101.0, 101.0)
            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)

            execute_count = 0
            expect(executor).to receive(:execute).once do |_message, deadline:|
              execute_count += 1
              signal_handlers.fetch('TERM').call

              expect(deadline).to be_nil
              true
            end
            expect(queue_poller).to receive(:poll) { |_options, &block| block.call([msg, msg]) }
            expect(executor).to receive(:shutdown).with(0)

            timed_poller.run
            expect(execute_count).to eq(1)
            expect(logger).to have_received(:info).with(/Shutdown timeout reached before posting 1 message\(s\)/)
          end

          it 'calls shutdown when interrupted' do
            allow(poller).to receive(:monotonic_now).and_return(100.0, 100.0)
            executor = double(Executor)
            expect(Executor).to receive(:new).and_return(executor)

            expect(Aws::SQS::QueuePoller).to receive(:new).and_return(queue_poller)
            expect(queue_poller).to receive(:poll).and_raise(Poller::Interrupt)

            expect(executor).to receive(:shutdown).with(42.0) # from options
            expect(poller).to receive(:exit) # no-op the exit

            poller.run
          end

          context 'queue without configuration' do
            let(:poller) { Poller.new(queues: [:not_defined]) }

            it 'raises an error' do
              expect { poller.run }.to raise_error(ArgumentError)
            end
          end

          context 'queue without url configuration' do
            let(:poller) { Poller.new(queues: [:no_url]) }

            it 'raises an error' do
              Aws::ActiveJob::SQS.configure do |config|
                config.queues[:no_url] = {}
              end
              expect { poller.run }.to raise_error(ArgumentError)
            end
          end

          context 'multiple queues' do
            let(:poller) do
              Poller.new(
                queues: %i[default other],
                visibility_timeout: 360,
                shutdown_timeout: 42
              )
            end

            before(:each) do
              Aws::ActiveJob::SQS.configure do |config|
                config.queues[:other] = { url: 'https://other-queue-url' }
              end
            end

            it 'starts a thread and polls for each queue' do
              thread = double(join: nil)
              allow(Thread).to receive(:new).and_yield.and_return(thread)

              queue_poller_default = double
              expect(Aws::SQS::QueuePoller).to receive(:new).with(
                'https://queue-url',
                { client: sqs_client }
              ).and_return(queue_poller_default)
              expect(queue_poller_default).to receive(:poll)

              queue_poller_other = double
              expect(Aws::SQS::QueuePoller).to receive(:new).with(
                'https://other-queue-url',
                { client: sqs_client }
              ).and_return(queue_poller_other)
              expect(queue_poller_other).to receive(:poll)

              poller.run
            end
          end
        end
      end
    end
  end
end
