#ifndef DISTRIBUTED_NET_HPP
#define DISTRIBUTED_NET_HPP

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

namespace distributed_net {

    inline void enable_unbuffered_logs() {
        std::cout.setf(std::ios::unitbuf);
        std::cerr.setf(std::ios::unitbuf);
    }

    inline std::string read_env_or_default(const char* name, const std::string& fallback) {
        const char* value = std::getenv(name);
        if (value == nullptr || *value == '\0') {
            return fallback;
        }

        return value;
    }

    inline uint16_t read_port_or_default(const char* name, uint16_t fallback) {
        const char* value = std::getenv(name);
        if (value == nullptr || *value == '\0') {
            return fallback;
        }

        char* end = nullptr;
        const unsigned long parsed = std::strtoul(value, &end, 10);
        if (*end != '\0' || parsed == 0 || parsed > 65535) {
            throw std::runtime_error(std::string("invalid port in ") + name + ": " + value);
        }

        return static_cast<uint16_t>(parsed);
    }

    inline int read_non_negative_env_or_default(const char* name, int fallback) {
        const char* value = std::getenv(name);
        if (value == nullptr || *value == '\0') {
            return fallback;
        }

        char* end = nullptr;
        const long parsed = std::strtol(value, &end, 10);
        if (*end != '\0' || parsed < 0) {
            throw std::runtime_error(std::string("invalid numeric value in ") + name + ": " + value);
        }

        return static_cast<int>(parsed);
    }

    inline uint64_t parse_uint64(const std::string& value, const char* context) {
        char* end = nullptr;
        const unsigned long long parsed = std::strtoull(value.c_str(), &end, 10);
        if (*end != '\0') {
            throw std::runtime_error(std::string("invalid integer in ") + context + ": " + value);
        }

        return static_cast<uint64_t>(parsed);
    }

    inline std::string trim_ascii(const std::string& value) {
        std::size_t begin = 0;
        while (begin < value.size() && std::isspace(static_cast<unsigned char>(value[begin])) != 0) {
            ++begin;
        }

        std::size_t end = value.size();
        while (end > begin && std::isspace(static_cast<unsigned char>(value[end - 1])) != 0) {
            --end;
        }

        return value.substr(begin, end - begin);
    }

    inline std::vector<uint64_t> read_uint64_list_env_or_default(const char* name, const std::string& fallback) {
        const std::string raw = read_env_or_default(name, fallback);
        std::vector<uint64_t> values;

        std::size_t start = 0;
        while (start <= raw.size()) {
            const std::size_t comma = raw.find(',', start);
            const std::string token = trim_ascii(raw.substr(
                    start,
                    comma == std::string::npos ? std::string::npos : comma - start
            ));

            if (!token.empty()) {
                values.push_back(parse_uint64(token, name));
            }

            if (comma == std::string::npos) {
                break;
            }

            start = comma + 1;
        }

        return values;
    }

    inline void send_all(int fd, const std::string& data) {
        const char* cursor = data.c_str();
        std::size_t left = data.size();

        while (left > 0) {
            const ssize_t written = write(fd, cursor, left);
            if (written < 0) {
                if (errno == EINTR) {
                    continue;
                }

                throw std::runtime_error(std::string("write: ") + std::strerror(errno));
            }

            left -= static_cast<std::size_t>(written);
            cursor += written;
        }
    }

    inline void send_line(int fd, const std::string& line) {
        send_all(fd, line + "\n");
    }

    inline std::string recv_line(int fd) {
        std::string result;
        char ch = '\0';

        while (true) {
            const ssize_t read_count = read(fd, &ch, 1);
            if (read_count < 0) {
                if (errno == EINTR) {
                    continue;
                }

                throw std::runtime_error(std::string("read: ") + std::strerror(errno));
            }

            if (read_count == 0) {
                return {};
            }

            if (ch == '\n') {
                return result;
            }

            result.push_back(ch);
        }
    }

    inline int connect_to_host(const std::string& host, uint16_t port) {
        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        addrinfo* result = nullptr;
        const std::string port_string = std::to_string(port);
        const int gai_error = getaddrinfo(host.c_str(), port_string.c_str(), &hints, &result);
        if (gai_error != 0) {
            throw std::runtime_error(std::string("getaddrinfo: ") + gai_strerror(gai_error));
        }

        int last_error = ECONNREFUSED;

        for (addrinfo* addr = result; addr != nullptr; addr = addr->ai_next) {
            const int fd = socket(addr->ai_family, addr->ai_socktype, addr->ai_protocol);
            if (fd < 0) {
                last_error = errno;
                continue;
            }

            if (connect(fd, addr->ai_addr, addr->ai_addrlen) == 0) {
                freeaddrinfo(result);
                return fd;
            }

            last_error = errno;
            close(fd);
        }

        freeaddrinfo(result);
        throw std::runtime_error(std::string("connect: ") + std::strerror(last_error));
    }

    inline int connect_with_retries(
            const std::string& host,
            uint16_t port,
            int retries,
            int retry_delay_ms,
            const std::string& label
    ) {
        for (int attempt = 0;; ++attempt) {
            try {
                return connect_to_host(host, port);
            } catch (const std::exception& ex) {
                if (attempt >= retries) {
                    throw;
                }

                std::cerr << label << ": connect attempt " << (attempt + 1)
                          << " failed: " << ex.what()
                          << ". Retrying in " << retry_delay_ms << " ms\n";
                std::this_thread::sleep_for(std::chrono::milliseconds(retry_delay_ms));
            }
        }
    }

    inline int create_listen_socket(uint16_t port, int backlog = 16) {
        const int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            throw std::runtime_error(std::string("socket: ") + std::strerror(errno));
        }

        int opt = 1;
        if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
            const std::string error = std::string("setsockopt: ") + std::strerror(errno);
            close(fd);
            throw std::runtime_error(error);
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(port);

        if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            const std::string error = std::string("bind: ") + std::strerror(errno);
            close(fd);
            throw std::runtime_error(error);
        }

        if (listen(fd, backlog) < 0) {
            const std::string error = std::string("listen: ") + std::strerror(errno);
            close(fd);
            throw std::runtime_error(error);
        }

        return fd;
    }

    inline std::string peer_to_string(const sockaddr_in& addr) {
        char buffer[INET_ADDRSTRLEN] = {};
        inet_ntop(AF_INET, &addr.sin_addr, buffer, sizeof(buffer));
        return std::string(buffer) + ":" + std::to_string(ntohs(addr.sin_port));
    }

}  // namespace distributed_net

#endif
