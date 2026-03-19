#include <iostream>
#include <string>
#include <stdexcept>
#include <cstring>
#include <cerrno>
#include <cstdlib>
#include <chrono>
#include <thread>
#include <unistd.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>


class TCPClient {
public:
    TCPClient(const std::string& server_ip, uint16_t port)
        : sock_fd_(-1), server_ip_(server_ip), port_(port) {}

    ~TCPClient() {
        if (sock_fd_ >= 0) {
            close(sock_fd_);
        }
    }

    void connect_to_server() {
        if (sock_fd_ >= 0) {
            close(sock_fd_);
            sock_fd_ = -1;
        }

        addrinfo hints{};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;

        addrinfo* result = nullptr;
        const std::string port_string = std::to_string(port_);
        const int gai_error = getaddrinfo(server_ip_.c_str(), port_string.c_str(), &hints, &result);
        if (gai_error != 0) {
            throw std::runtime_error(std::string("getaddrinfo: ") + gai_strerror(gai_error));
        }

        for (addrinfo* addr = result; addr != nullptr; addr = addr->ai_next) {
            sock_fd_ = socket(addr->ai_family, addr->ai_socktype, addr->ai_protocol);
            if (sock_fd_ < 0) {
                continue;
            }

            if (connect(sock_fd_, addr->ai_addr, addr->ai_addrlen) == 0) {
                freeaddrinfo(result);
                std::cout << "Client: connected to " << server_ip_ << ":" << port_ << "\n";
                return;
            }

            close(sock_fd_);
            sock_fd_ = -1;
        }

        freeaddrinfo(result);
        throw std::runtime_error(std::string("connect: ") + strerror(errno));
    }

    void run_interactive() {
        std::string input;

        while (true) {
            std::cout << "Enter message (PING to get PONG, EXIT to quit): ";
            if (!std::getline(std::cin, input)) {
                std::cout << "\nClient: stdin closed, exiting\n";
                break;
            }

            if (input == "EXIT" || input == "exit") {
                std::cout << "Client: exiting by user request\n";
                break;
            }

            std::string msg = input + "\n";

            try {
                send_message(msg);
            } catch (const std::exception& ex) {
                std::cerr << "Client: write error: " << ex.what() << "\n";
                break;
            }

            std::string resp;
            try {
                resp = recv_line();
            } catch (const std::exception& ex) {
                std::cerr << "Client: read error: " << ex.what() << "\n";
                break;
            }

            if (resp.empty()) {
                std::cout << "Client: server closed connection\n";
                break;
            }

            if (resp == "PONG\n") {
                std::cout << "Client: got PONG\n";
            } else {
                std::cerr << "Client: server reported error: " << resp;
                break;
            }
        }
    }

private:
    int sock_fd_;
    std::string server_ip_;
    uint16_t port_;

    void send_message(const std::string& msg) {
        const char* p = msg.c_str();
        size_t left = msg.size();

        while (left > 0) {
            ssize_t n = write(sock_fd_, p, left);
            if (n < 0) {
                if (errno == EINTR) continue;
                throw std::runtime_error(std::string("write: ") + strerror(errno));
            }
            left -= static_cast<size_t>(n);
            p += n;
        }
    }

    std::string recv_line() {
        std::string result;
        char c;

        while (true) {
            ssize_t n = read(sock_fd_, &c, 1);
            if (n < 0) {
                if (errno == EINTR) continue;
                throw std::runtime_error(std::string("read: ") + strerror(errno));
            }
            if (n == 0) {
                return std::string();
            }
            result.push_back(c);
            if (c == '\n') break;
        }
        return result;
    }
};

namespace {

std::string read_env_or_default(const char* name, const std::string& fallback) {
    const char* value = std::getenv(name);
    if (value == nullptr || *value == '\0') {
        return fallback;
    }

    return value;
}

uint16_t read_port_or_default(const char* name, uint16_t fallback) {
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

int read_non_negative_env_or_default(const char* name, int fallback) {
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

}

int main() {
    try {
        std::cout.setf(std::ios::unitbuf);
        std::cerr.setf(std::ios::unitbuf);

        const std::string server_host = read_env_or_default("SERVER_HOST", "127.0.0.1");
        const uint16_t server_port = read_port_or_default("SERVER_PORT", 54321);
        const int retries = read_non_negative_env_or_default("CLIENT_CONNECT_RETRIES", 10);
        const int retry_delay_ms = read_non_negative_env_or_default("CLIENT_RETRY_DELAY_MS", 1000);

        TCPClient client(server_host, server_port);

        for (int attempt = 0;; ++attempt) {
            try {
                client.connect_to_server();
                break;
            } catch (const std::exception& ex) {
                if (attempt >= retries) {
                    throw;
                }

                std::cerr << "Client: connect attempt " << (attempt + 1)
                          << " failed: " << ex.what()
                          << ". Retrying in " << retry_delay_ms << " ms\n";
                std::this_thread::sleep_for(std::chrono::milliseconds(retry_delay_ms));
            }
        }

        client.run_interactive();
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << "\n";
        return 1;
    }
    return 0;
}
