#include "distributed_net.h"

#include <sstream>
#include <string>
#include <unistd.h>

namespace {

    bool is_prime(uint64_t value) {
        if (value < 2) {
            return false;
        }
        if (value == 2) {
            return true;
        }
        if (value % 2 == 0) {
            return false;
        }

        for (uint64_t divisor = 3; divisor * divisor <= value; divisor += 2) {
            if (value % divisor == 0) {
                return false;
            }
        }

        return true;
    }

    uint64_t count_primes_up_to(uint64_t limit) {
        uint64_t count = 0;
        for (uint64_t value = 2; value <= limit; ++value) {
            if (is_prime(value)) {
                ++count;
            }
        }
        return count;
    }

    std::string default_consumer_name() {
        char hostname[256] = {};
        if (gethostname(hostname, sizeof(hostname)) != 0) {
            return "consumer-" + std::to_string(getpid());
        }

        return std::string(hostname);
    }

}

int main() {
    try {
        distributed_net::enable_unbuffered_logs();

        const std::string broker_host = distributed_net::read_env_or_default("BROKER_HOST", "broker");
        const uint16_t broker_port = distributed_net::read_port_or_default("BROKER_PORT", 65432);
        const std::string consumer_name = distributed_net::read_env_or_default("CONSUMER_NAME", default_consumer_name());
        const int retries = distributed_net::read_non_negative_env_or_default("CONSUMER_CONNECT_RETRIES", 10);
        const int retry_delay_ms = distributed_net::read_non_negative_env_or_default("CONSUMER_RETRY_DELAY_MS", 1000);

        const int fd = distributed_net::connect_with_retries(
                broker_host,
                broker_port,
                retries,
                retry_delay_ms,
                "Consumer"
        );

        std::cout << "Consumer " << consumer_name << ": connected to " << broker_host << ":" << broker_port << "\n";

        distributed_net::send_line(fd, "CONSUMER " + consumer_name);
        const std::string ready_line = distributed_net::recv_line(fd);
        if (ready_line != "READY") {
            throw std::runtime_error("unexpected broker response: " + ready_line);
        }

        while (true) {
            distributed_net::send_line(fd, "GET");
            const std::string line = distributed_net::recv_line(fd);
            if (line.empty()) {
                throw std::runtime_error("broker closed connection unexpectedly");
            }

            if (line == "STOP") {
                std::cout << "Consumer " << consumer_name << ": no more tasks, exiting\n";
                break;
            }

            std::istringstream input(line);
            std::string command;
            std::string task_id_token;
            std::string value_token;
            input >> command >> task_id_token >> value_token;
            if (command != "TASK" || task_id_token.empty() || value_token.empty()) {
                throw std::runtime_error("unexpected broker line: " + line);
            }

            const int task_id = static_cast<int>(distributed_net::parse_uint64(task_id_token, "TASK id"));
            const uint64_t limit = distributed_net::parse_uint64(value_token, "TASK value");
            const uint64_t output = count_primes_up_to(limit);

            std::cout << "Consumer " << consumer_name
                      << ": task #" << task_id
                      << " value=" << limit
                      << " output=" << output << "\n";

            distributed_net::send_line(fd, "RESULT " + std::to_string(task_id) + " " + std::to_string(output));
            const std::string ack = distributed_net::recv_line(fd);
            if (ack != "ACK") {
                throw std::runtime_error("unexpected ACK line: " + ack);
            }
        }

        close(fd);
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}