#include "distributed_net.h"

#include <sstream>
#include <string>
#include <unistd.h>
#include <vector>

namespace {

    struct ProducedResult {
        int id;
        uint64_t input;
        uint64_t output;
        std::string consumer_name;
    };

    ProducedResult parse_result_line(const std::string& line) {
        std::istringstream input(line);
        std::string command;
        std::string id_token;
        std::string input_token;
        std::string output_token;
        std::string consumer_name;

        input >> command >> id_token >> input_token >> output_token >> consumer_name;
        if (command != "RESULT" || id_token.empty() || input_token.empty() || output_token.empty() || consumer_name.empty()) {
            throw std::runtime_error("malformed RESULT line: " + line);
        }

        return ProducedResult{
                static_cast<int>(distributed_net::parse_uint64(id_token, "RESULT id")),
                distributed_net::parse_uint64(input_token, "RESULT input"),
                distributed_net::parse_uint64(output_token, "RESULT output"),
                consumer_name,
        };
    }

}  // namespace

int main() {
    try {
        distributed_net::enable_unbuffered_logs();

        const std::string broker_host = distributed_net::read_env_or_default("BROKER_HOST", "broker");
        const uint16_t broker_port = distributed_net::read_port_or_default("BROKER_PORT", 65432);
        const int retries = distributed_net::read_non_negative_env_or_default("PRODUCER_CONNECT_RETRIES", 10);
        const int retry_delay_ms = distributed_net::read_non_negative_env_or_default("PRODUCER_RETRY_DELAY_MS", 1000);
        const std::vector<uint64_t> task_values = distributed_net::read_uint64_list_env_or_default(
                "PRODUCER_TASK_VALUES",
                "20000,22000,24000,26000,28000,30000"
        );

        const int fd = distributed_net::connect_with_retries(
                broker_host,
                broker_port,
                retries,
                retry_delay_ms,
                "Producer"
        );

        std::cout << "Producer: connected to " << broker_host << ":" << broker_port << "\n";

        distributed_net::send_line(fd, "PRODUCER");
        const std::string ready_line = distributed_net::recv_line(fd);
        if (ready_line != "READY") {
            throw std::runtime_error("unexpected broker response: " + ready_line);
        }

        for (uint64_t value : task_values) {
            distributed_net::send_line(fd, "TASK " + std::to_string(value));
            std::cout << "Producer: submitted task value=" << value << "\n";
        }

        distributed_net::send_line(fd, "SUBMIT_DONE");
        std::cout << "Producer: waiting for distributed results\n";

        while (true) {
            const std::string line = distributed_net::recv_line(fd);
            if (line.empty()) {
                throw std::runtime_error("broker closed connection before sending SUMMARY");
            }

            if (line.rfind("RESULT ", 0) == 0) {
                const ProducedResult result = parse_result_line(line);
                std::cout << "Producer: task #" << result.id
                          << " input=" << result.input
                          << " output=" << result.output
                          << " consumer=" << result.consumer_name << "\n";
                continue;
            }

            if (line.rfind("SUMMARY ", 0) == 0) {
                std::istringstream input(line);
                std::string command;
                std::string task_count_token;
                std::string consumer_count_token;
                input >> command >> task_count_token >> consumer_count_token;
                if (task_count_token.empty() || consumer_count_token.empty()) {
                    throw std::runtime_error("malformed SUMMARY line: " + line);
                }

                std::cout << "Producer: completed "
                          << distributed_net::parse_uint64(task_count_token, "SUMMARY tasks")
                          << " tasks using "
                          << distributed_net::parse_uint64(consumer_count_token, "SUMMARY consumers")
                          << " consumers\n";
                break;
            }

            throw std::runtime_error("unexpected broker line: " + line);
        }

        close(fd);
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}