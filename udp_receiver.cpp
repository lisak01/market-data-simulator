#include <iostream>
#include <string>
#include <sstream>
#include <map>
#include <vector>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <algorithm>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <errno.h>

constexpr int UDP_PORT = 9001;
constexpr int BUFFER_SIZE = 4096;
constexpr double ANOMALY_THRESHOLD = 0.005;

struct InstrumentStats {
    double last_price = 0.0;
    long tick_count = 0;
    long anomalies = 0;
    std::vector<double> prices;
};

std::map<std::string, InstrumentStats> stats;

// JSON-Helfer: sucht Wert zu einem Schlüssel (auch bei Zahlen ohne Anführungszeichen)
std::string json_get(const std::string& json, const std::string& key) {
    std::string search = "\"" + key + "\"";
    size_t pos = json.find(search);
    if (pos == std::string::npos) return "";
    pos = json.find(':', pos) + 1;
    while (pos < json.size() && (json[pos] == ' ' || json[pos] == '\t' || json[pos] == '\n' || json[pos] == '\r'))
        pos++;
    if (json[pos] == '"') {
        size_t start = pos + 1;
        size_t end = json.find('"', start);
        return json.substr(start, end - start);
    }
    size_t end = json.find_first_of(",}\n\r", pos);
    if (end == std::string::npos) end = json.size();
    std::string val = json.substr(pos, end - pos);
    // whitespace am Ende entfernen
    while (!val.empty() && (val.back() == ' ' || val.back() == '\t' || val.back() == '\n' || val.back() == '\r'))
        val.pop_back();
    return val;
}

std::string now() {
    time_t t = time(nullptr);
    struct tm* tm_info = localtime(&t);
    char buf[9];
    strftime(buf, sizeof(buf), "%H:%M:%S", tm_info);
    return std::string(buf);
}

void process(const std::string& line) {
    // Rohdaten für Debug (nur einmal pro Paket ausgegeben, daher hier nicht)
    if (json_get(line, "type") != "TICK") return;
    std::string sym = json_get(line, "symbol");
    if (sym.empty()) return;
    double last, bid, ask;
    try {
        last = std::stod(json_get(line, "last"));
        bid  = std::stod(json_get(line, "bid"));
        ask  = std::stod(json_get(line, "ask"));
    } catch (...) { return; }

    auto& s = stats[sym];
    if (s.last_price > 0.0) {
        double chg = std::abs(last - s.last_price) / s.last_price;
        if (chg > ANOMALY_THRESHOLD) {
            s.anomalies++;
            std::cout << now() << " [ANOMALY]  " << sym
                      << "  " << s.last_price << " -> " << last
                      << "  (" << std::fixed << std::setprecision(3)
                      << chg * 100 << "%)" << std::endl;
        }
    }
    s.last_price = last;
    s.tick_count++;
    s.prices.push_back(last);
    if (s.prices.size() > 20) s.prices.erase(s.prices.begin());

    if (s.tick_count % 10 == 0) {
        double ma = 0;
        for (auto p : s.prices) ma += p;
        ma /= s.prices.size();
        std::cout << now() << " [TICK]  "
                  << std::left << std::setw(6) << sym
                  << "  last=" << std::fixed << std::setprecision(2) << std::setw(10) << last
                  << "  MA20=" << std::setw(10) << ma
                  << "  spread=" << std::setprecision(4) << (ask - bid)
                  << "  ticks=" << s.tick_count
                  << "  anomalies=" << s.anomalies << std::endl;
    }
}

int main() {
    std::cout << "=== Market Data UDP Receiver (C++/POSIX) ===" << std::endl;
    std::cout << "Port: " << UDP_PORT << "  |  Anomaly threshold: 0.5%" << std::endl;
    std::cout << "=============================================" << std::endl;

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) {
        std::cerr << "Socket error: " << strerror(errno) << std::endl;
        return 1;
    }

    int opt = 1;
    if (setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        std::cerr << "setsockopt(SO_REUSEADDR) error: " << strerror(errno) << std::endl;
        close(sock);
        return 1;
    }

    struct sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_port        = htons(UDP_PORT);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);   // an alle Schnittstellen binden

    if (bind(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        std::cerr << "Bind error: " << strerror(errno) << std::endl;
        close(sock);
        return 1;
    }

    std::cout << now() << " [UDP] Receiver bound to 0.0.0.0:" << UDP_PORT
              << " – waiting for data..." << std::endl;

    char buf[BUFFER_SIZE];
    struct sockaddr_in sender{};
    socklen_t slen = sizeof(sender);

    while (true) {
        ssize_t n = recvfrom(sock, buf, BUFFER_SIZE - 1, 0,
                             (struct sockaddr*)&sender, &slen);
        if (n < 0) {
            std::cerr << "recvfrom error: " << strerror(errno) << std::endl;
            continue;
        }
        buf[n] = '\0';

        // Debug: Zeige die empfangene Rohdaten (erste 120 Zeichen)
        std::string raw(buf);
        std::cout << now() << " [RAW] received " << n << " bytes from "
                  << inet_ntoa(sender.sin_addr) << ":" << ntohs(sender.sin_port)
                  << " -> " << raw.substr(0, std::min<size_t>(120, raw.size()))
                  << (raw.size() > 120 ? "..." : "") << std::endl;

        // Verarbeite jede Zeile (falls mehrere JSONs in einem Paket)
        std::istringstream ss(buf);
        std::string line;
        while (std::getline(ss, line)) {
            if (!line.empty()) process(line);
        }
    }

    close(sock);
    return 0;
}