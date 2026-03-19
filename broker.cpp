#include "distributed_net.h"

#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <queue>
#include <set>
#include <sstream>
#include <string>
#include <thread>

namespace {

    using distributed_net::recv_line;
    using distributed_net::send_line;

    struct Task {
        int id = 0;
        uint64_t value = 0;
    };

    struct Result {
        int id = 0;
        uint64_t input = 0;
        uint64_t output = 0;
        std::string consumer_name;
    };

    struct AssignedTask {
        Task task;
        std::string consumer_name;
    };

    class TaskBrokerState {
    public:
        int submit_task(uint64_t value) {
            std::lock_guard<std::mutex> lock(mutex_);
            const int id = next_task_id_++;
            pending_.push(Task{id, value});
            tasks_cv_.notify_one();
            return id;
        }

        void mark_submission_complete() {
            std::lock_guard<std::mutex> lock(mutex_);
            producer_done_ = true;
            tasks_cv_.notify_all();
            results_cv_.notify_all();
        }

        Task wait_for_task(const std::string& consumer_name, bool& should_stop) {
            std::unique_lock<std::mutex> lock(mutex_);
            tasks_cv_.wait(lock, [&] {
                return !pending_.empty() || should_stop_locked();
            });

            if (should_stop_locked()) {
                should_stop = true;
                return Task{};
            }

            Task task = pending_.front();
            pending_.pop();
            in_progress_[task.id] = AssignedTask{task, consumer_name};
            should_stop = false;
            return task;
        }

        Task requeue_or_release(int task_id, const std::string& consumer_name) {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = in_progress_.find(task_id);
            if (it == in_progress_.end() || it->second.consumer_name != consumer_name) {
                return Task{};
            }

            const Task task = it->second.task;
            in_progress_.erase(it);
            pending_.push(task);
            tasks_cv_.notify_one();
            return task;
        }

        void complete_task(int task_id, uint64_t output, const std::string& consumer_name) {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto it = in_progress_.find(task_id);
            if (it == in_progress_.end()) {
                throw std::runtime_error("received result for unknown task " + std::to_string(task_id));
            }
            if (it->second.consumer_name != consumer_name) {
                throw std::runtime_error("consumer mismatch for task " + std::to_string(task_id));
            }

            const Task task = it->second.task;
            in_progress_.erase(it);
            completed_[task.id] = Result{task.id, task.value, output, consumer_name};
            results_cv_.notify_all();

            if (should_stop_locked()) {
                tasks_cv_.notify_all();
            }
        }

        std::vector<Result> wait_for_all_results() {
            std::unique_lock<std::mutex> lock(mutex_);
            results_cv_.wait(lock, [&] {
                return producer_done_ && pending_.empty() && in_progress_.empty();
            });

            std::vector<Result> ordered_results;
            ordered_results.reserve(completed_.size());
            for (const auto& entry : completed_) {
                ordered_results.push_back(entry.second);
            }
            return ordered_results;
        }

    private:
        bool should_stop_locked() const {
            return producer_done_ && pending_.empty() && in_progress_.empty();
        }

        std::mutex mutex_;
        std::condition_variable tasks_cv_;
        std::condition_variable results_cv_;
        std::queue<Task> pending_;
        std::map<int, AssignedTask> in_progress_;
        std::map<int, Result> completed_;
        bool producer_done_ = false;
        int next_task_id_ = 1;
    };

    void handle_producer(int fd, TaskBrokerState& state, const std::string& peer) {
        send_line(fd, "READY");

        while (true) {
            const std::string line = recv_line(fd);
            if (line.empty()) {
                throw std::runtime_error("producer disconnected before SUBMIT_DONE");
            }

            std::istringstream input(line);
            std::string command;
            input >> command;

            if (command == "TASK") {
                std::string value_token;
                input >> value_token;
                if (value_token.empty()) {
                    throw std::runtime_error("producer sent malformed TASK command");
                }

                const uint64_t value = distributed_net::parse_uint64(value_token, "TASK");
                const int task_id = state.submit_task(value);
                std::cout << "Broker: queued task #" << task_id
                          << " value=" << value
                          << " from producer " << peer << "\n";
                continue;
            }

            if (command == "SUBMIT_DONE") {
                state.mark_submission_complete();
                std::cout << "Broker: producer " << peer << " finished submission\n";

                const std::vector<Result> results = state.wait_for_all_results();
                std::set<std::string> consumers_used;

                for (const Result& result : results) {
                    consumers_used.insert(result.consumer_name);
                    send_line(
                            fd,
                            "RESULT " + std::to_string(result.id) + " "
                            + std::to_string(result.input) + " "
                            + std::to_string(result.output) + " "
                            + result.consumer_name
                    );
                }

                send_line(
                        fd,
                        "SUMMARY " + std::to_string(results.size()) + " " + std::to_string(consumers_used.size())
                );
                std::cout << "Broker: all tasks finished, sent summary to producer " << peer << "\n";
                return;
            }

            throw std::runtime_error("unknown producer command: " + line);
        }
    }

    void handle_consumer(int fd, TaskBrokerState& state, const std::string& line, const std::string& peer) {
        const std::string consumer_name = distributed_net::trim_ascii(line.substr(std::string("CONSUMER").size()));
        if (consumer_name.empty()) {
            throw std::runtime_error("consumer name is empty");
        }

        send_line(fd, "READY");
        std::cout << "Broker: consumer " << consumer_name << " connected from " << peer << "\n";

        int assigned_task_id = 0;

        try {
            while (true) {
                const std::string command_line = recv_line(fd);
                if (command_line.empty()) {
                    throw std::runtime_error("consumer disconnected");
                }

                std::istringstream input(command_line);
                std::string command;
                input >> command;

                if (command == "GET") {
                    if (assigned_task_id != 0) {
                        throw std::runtime_error("consumer requested a new task before finishing the previous one");
                    }

                    bool should_stop = false;
                    const Task task = state.wait_for_task(consumer_name, should_stop);
                    if (should_stop) {
                        send_line(fd, "STOP");
                        std::cout << "Broker: consumer " << consumer_name << " has no more work\n";
                        return;
                    }

                    assigned_task_id = task.id;
                    send_line(fd, "TASK " + std::to_string(task.id) + " " + std::to_string(task.value));
                    std::cout << "Broker: assigned task #" << task.id
                              << " value=" << task.value
                              << " to " << consumer_name << "\n";
                    continue;
                }

                if (command == "RESULT") {
                    std::string task_id_token;
                    std::string output_token;
                    input >> task_id_token >> output_token;
                    if (task_id_token.empty() || output_token.empty()) {
                        throw std::runtime_error("consumer sent malformed RESULT command");
                    }

                    const int task_id = static_cast<int>(distributed_net::parse_uint64(task_id_token, "RESULT task id"));
                    const uint64_t output = distributed_net::parse_uint64(output_token, "RESULT output");
                    if (assigned_task_id != task_id) {
                        throw std::runtime_error("consumer returned unexpected task id " + std::to_string(task_id));
                    }

                    state.complete_task(task_id, output, consumer_name);
                    assigned_task_id = 0;
                    send_line(fd, "ACK");
                    std::cout << "Broker: accepted result for task #" << task_id
                              << " from " << consumer_name
                              << " output=" << output << "\n";
                    continue;
                }

                throw std::runtime_error("unknown consumer command: " + command_line);
            }
        } catch (...) {
            if (assigned_task_id != 0) {
                const Task task = state.requeue_or_release(assigned_task_id, consumer_name);
                if (task.id != 0) {
                    std::cout << "Broker: requeued task #" << task.id
                              << " after disconnect of " << consumer_name << "\n";
                }
            }
            throw;
        }
    }

    void handle_client(int fd, sockaddr_in peer_addr, TaskBrokerState& state) {
        const std::string peer = distributed_net::peer_to_string(peer_addr);

        try {
            const std::string line = recv_line(fd);
            if (line.empty()) {
                close(fd);
                return;
            }

            if (line == "PRODUCER") {
                std::cout << "Broker: producer connected from " << peer << "\n";
                handle_producer(fd, state, peer);
            } else if (line.rfind("CONSUMER", 0) == 0) {
                handle_consumer(fd, state, line, peer);
            } else {
                throw std::runtime_error("unknown role: " + line);
            }
        } catch (const std::exception& ex) {
            std::cerr << "Broker: connection " << peer << " failed: " << ex.what() << "\n";
        }

        close(fd);
    }

}

int main() {
    try {
        distributed_net::enable_unbuffered_logs();

        const uint16_t port = distributed_net::read_port_or_default("BROKER_PORT", 65432);
        const int listen_fd = distributed_net::create_listen_socket(port);
        TaskBrokerState state;

        std::cout << "Broker: listening on port " << port << "\n";

        while (true) {
            sockaddr_in peer_addr{};
            socklen_t peer_len = sizeof(peer_addr);

            const int client_fd = accept(listen_fd, reinterpret_cast<sockaddr*>(&peer_addr), &peer_len);
            if (client_fd < 0) {
                if (errno == EINTR) {
                    continue;
                }

                std::cerr << "Broker: accept error: " << std::strerror(errno) << "\n";
                continue;
            }

            std::thread(handle_client, client_fd, peer_addr, std::ref(state)).detach();
        }
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}
