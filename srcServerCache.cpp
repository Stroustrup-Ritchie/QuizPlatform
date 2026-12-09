#include <bits/stdc++.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <errno.h>
#include <pthread.h>
#include <curl/curl.h>
#include <nlohmann/json.hpp>

using namespace std;
using json = nlohmann::json;

ofstream outFile("log.txt");
const string ROLLNO = "CS23BTECH11042";
const string BASE_URL = "http://192.168.50.142:25000";

map<string, int> leaderboard;
pthread_mutex_t leaderboardLock = PTHREAD_MUTEX_INITIALIZER;

map<string, json> lastQuizSent;
pthread_mutex_t quizLock = PTHREAD_MUTEX_INITIALIZER;

pthread_mutex_t genreMtx = PTHREAD_MUTEX_INITIALIZER;
set<string> generatingGenres;

pthread_mutex_t printMtx = PTHREAD_MUTEX_INITIALIZER;

template <typename Key, typename Value>
class LFUCache
{
private:
    struct Node
    {
        Key key;
        Value value;
        int freq;
    };

    size_t capacity;
    // list of nodes ordered by frequency (lowest freq at back)
    std::list<Node> cacheList;
    std::unordered_map<Key, typename std::list<Node>::iterator> cacheMap;
    pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

public:
    LFUCache(size_t cap) : capacity(cap) {}

    bool get(const Key &key, Value &value)
    {
        pthread_mutex_lock(&lock);
        auto it = cacheMap.find(key);
        if (it == cacheMap.end())
        {
            pthread_mutex_unlock(&lock);
            return false;
        }

        // increase frequency
        it->second->freq++;

        // reorder: move node to front if higher freq
        auto nodeIt = it->second;
        Node node = *nodeIt;
        cacheList.erase(nodeIt);

        // insert before first node with <= freq
        auto insertPos = cacheList.begin();
        while (insertPos != cacheList.end() && insertPos->freq >= node.freq)
            ++insertPos;

        auto newIt = cacheList.insert(insertPos, node);
        cacheMap[key] = newIt;

        value = newIt->value;
        pthread_mutex_unlock(&lock);
        return true;
    }

    void put(const Key &key, const Value &value)
    {
        pthread_mutex_lock(&lock);

        auto it = cacheMap.find(key);
        if (it != cacheMap.end())
        {
            // update value and frequency
            it->second->value = value;
            it->second->freq++;

            Node node = *(it->second);
            cacheList.erase(it->second);

            auto insertPos = cacheList.begin();
            while (insertPos != cacheList.end() && insertPos->freq >= node.freq)
                ++insertPos;

            auto newIt = cacheList.insert(insertPos, node);
            cacheMap[key] = newIt;

            pthread_mutex_unlock(&lock);
            return;
        }

        // eviction if full
        if (cacheList.size() == capacity)
        {
            auto last = cacheList.back();
            cacheMap.erase(last.key);
            cacheList.pop_back();
        }

        Node node = {key, value, 1};
        auto insertPos = cacheList.begin();
        while (insertPos != cacheList.end() && insertPos->freq >= node.freq)
            ++insertPos;

        auto newIt = cacheList.insert(insertPos, node);
        cacheMap[key] = newIt;

        pthread_mutex_unlock(&lock);
    }
};

// global cache, say max 50 quizzes
LFUCache<string, json> quizCache(10);

size_t WriteCallback(void *contents, size_t size, size_t nmemb, void *userp)
{
    ((string *)userp)->append((char *)contents, size * nmemb);
    return size * nmemb;
}

string httpPost(const string &url, const string &payload)
{
    CURL *curl = curl_easy_init();
    string response;
    if (curl)
    {
        struct curl_slist *headers = NULL;
        headers = curl_slist_append(headers, "Content-Type: application/json");
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, payload.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
        CURLcode res = curl_easy_perform(curl);
        if (res != CURLE_OK)
        {
            response = string("CURL error: ") + curl_easy_strerror(res);
        }
        curl_slist_free_all(headers);
        curl_easy_cleanup(curl);
    }
    return response;
}

json parseLLMResponse(const string &quizResponse)
{
    json quizJson;
    vector<json> questions;

    try
    {
        json raw = json::parse(quizResponse);
        string content = raw["choices"][0]["message"]["content"];
        istringstream iss(content);
        string line, q, a;
        vector<string> opts;

        while (getline(iss, line))
        {
            line.erase(0, line.find_first_not_of(" \t")); // trim leading spaces
            if (line.empty())
                continue;

            // check if line starts with number + dot (like "1.") or "Q"
            if (line.size() >= 2 && (isdigit(line[0]) || line.rfind("Q", 0) == 0))
            {
                if (!q.empty())
                {
                    questions.push_back({{"q", q}, {"options", opts}, {"a", a}});
                    opts.clear();
                    a.clear();
                }

                q = line; // keep the full line as question text
            }
            else if (line.rfind("A)", 0) == 0 || line.rfind("B)", 0) == 0 ||
                     line.rfind("C)", 0) == 0 || line.rfind("D)", 0) == 0)
            {
                opts.push_back(line);
            }
            else if (line.rfind("Answer:", 0) == 0)
            {
                a = line.substr(7);
                a.erase(0, a.find_first_not_of(" \t"));
            }
        }

        // push last question
        if (!q.empty())
        {
            questions.push_back({{"q", q}, {"options", opts}, {"a", a}});
        }

        quizJson["questions"] = questions;
    }

    catch (const exception &e)
    {
        quizJson = {
            {"questions", {{{"q", "Failed to parse LLM output."}, {"options", {quizResponse}}, {"a", ""}}}}};
        cerr << "LLM parsing error: " << e.what() << endl;
    }

    return quizJson;
}

// --- Per client state ---
struct ClientInfo
{
    int sock;
    string rollno;
    bool isAlive;
    time_t lastSeen;
    string clientIP;
    int clientPort;

    ClientInfo(int s = -1, const string &ip = "", int port = 0)
        : sock(s), rollno(""), isAlive(true), lastSeen(time(nullptr)), clientIP(ip), clientPort(port) {}
};

// quizWorker: generate quiz from LLM, store lastQuizSent[rollno], send $3<json> to client
void *quizWorker(void *arg)
{
    auto *ctx = (pair<ClientInfo *, string> *)arg;
    ClientInfo *info = ctx->first;
    string genre = ctx->second;

    pthread_mutex_lock(&printMtx);
    outFile << "Question Paper request received for "
            << info->clientIP << ":" << info->clientPort << endl;
    pthread_mutex_unlock(&printMtx);
    int sock = info->sock;
    string roll = info->rollno;

    json quizJson;

    // Step 1: Try cache
    if (quizCache.get(genre, quizJson))
    {
        pthread_mutex_lock(&printMtx);
        outFile << "Cache hit for genre: " << genre << endl;
        pthread_mutex_unlock(&printMtx);
    }

    else
    {
        bool iAmGenerator = false;

        // Step 2: Try to mark myself as the generator
        pthread_mutex_lock(&genreMtx);
        if (generatingGenres.count(genre) == 0)
        {
            generatingGenres.insert(genre);
            iAmGenerator = true;
        }
        pthread_mutex_unlock(&genreMtx);

        if (iAmGenerator)
        {
            pthread_mutex_lock(&printMtx);
            // Step 3: Actually generate quiz
            outFile << "Cache miss for genre: " << genre
                    << ". Generating quiz..." << endl;
            pthread_mutex_unlock(&printMtx);
            // --- Reserve LLM ---
            json reservePayload = {{"rollno", ROLLNO}};
            httpPost(BASE_URL + "/reserve", reservePayload.dump());

            // --- Ask LLM to generate quiz ---
            json quizPayload = {
                {"rollno", ROLLNO},
                {"messages", {{{"role", "system"}, {"content", "You are a trivia generator. Given a genre, output exactly 10 multiple-choice "
                                                               "questions. Each question must have 4 options (A, B, C, D) and one correct answer. "
                                                               "Format strictly as plain text like this:\n"
                                                               "Q1) ...\nA) ...\nB) ...\nC) ...\nD) ...\nAnswer: B\n(repeat for 10 questions)"}},
                              {{"role", "user"}, {"content", "Generate 10 MCQ trivia questions about " + genre + "."}}}},
                {"temperature", 0.0},
                {"max_tokens", 1200}};

            string quizResponse = httpPost(BASE_URL + "/generate_quiz", quizPayload.dump());
            quizJson = parseLLMResponse(quizResponse);
            // Step 4: Put in cache
            quizCache.put(genre, quizJson);

            // Step 5: Release genre lock
            pthread_mutex_lock(&genreMtx);
            generatingGenres.erase(genre);
            pthread_mutex_unlock(&genreMtx);
        }
        else
        {
            // Step 6: Wait until the generator finishes
            while (!quizCache.get(genre, quizJson))
            {
                usleep(100000); // sleep 100ms
            }

            pthread_mutex_lock(&printMtx);
            outFile << "Cache hit (after wait) for genre: " << genre << endl;
            pthread_mutex_unlock(&printMtx);
        }
    }

    // Step 7: Store quiz for this roll
    pthread_mutex_lock(&quizLock);
    lastQuizSent[roll] = quizJson;
    pthread_mutex_unlock(&quizLock);

    // Step 8: Send quiz to client
    string payload = "$3" + quizJson.dump();
    send(sock, payload.c_str(), payload.size(), 0);

    pthread_mutex_lock(&printMtx);
    outFile << "Question Paper sent for "
            << info->clientIP << ":" << info->clientPort << endl;
    pthread_mutex_unlock(&printMtx);

    return nullptr;
}

// leaderboardWorker: build leaderboard JSON and send $2|<json>
void *leaderboardWorker(void *arg)
{
    ClientInfo *info = (ClientInfo *)arg;
    int sock = info->sock;
    string roll = info->rollno;

    // Log receipt
    pthread_mutex_lock(&printMtx);
    outFile << "Leaderboard request received for " << info->clientIP << ":" << info->clientPort << endl;
    pthread_mutex_unlock(&printMtx);

    // wait until this client has a score
    bool hasScore = false;
    while (!hasScore)
    {
        pthread_mutex_lock(&leaderboardLock);
        hasScore = (leaderboard.find(roll) != leaderboard.end());
        pthread_mutex_unlock(&leaderboardLock);

        if (!hasScore)
            std::this_thread::sleep_for(std::chrono::milliseconds(50)); // small wait
    }

    // copy and sort leaderboard
    vector<pair<string, int>> sortedLB;
    {
        pthread_mutex_lock(&leaderboardLock);
        for (auto &p : leaderboard)
            sortedLB.push_back(p);
        pthread_mutex_unlock(&leaderboardLock);
    }

    sort(sortedLB.begin(), sortedLB.end(), [](const auto &a, const auto &b)
         { return a.second > b.second; });

    // prepare JSON
    json lbJson;
    for (auto &p : sortedLB)
        lbJson["leaderboard"].push_back({{"rollno", p.first}, {"score", p.second}});

    // send to client
    string payload = "$2" + lbJson.dump();
    send(sock, payload.c_str(), payload.size(), 0);

    // log
    pthread_mutex_lock(&printMtx);
    outFile << "Leaderboard request sent for " << info->clientIP << ":" << info->clientPort << endl;
    pthread_mutex_unlock(&printMtx);

    return nullptr;
}

void *KeepAliveLoop(void *arg)
{
    ClientInfo *info = (ClientInfo *)arg;
    while (info->isAlive)
    {
        sleep(5);

        // send ping
        string ping = "$1";

        // send error -> assume socket dead and let receiver cleanup
        if (send(info->sock, ping.c_str(), ping.size(), 0) <= 0)
            break;

        // check timeout (2 * interval)
        time_t now = time(nullptr);
        if (now - info->lastSeen > 10)
        {
            pthread_mutex_lock(&printMtx);
            cerr << "Client timed out (rollno=" << info->rollno << ")\n";
            pthread_mutex_unlock(&printMtx);
            close(info->sock);

            pthread_mutex_lock(&leaderboardLock);
            if (!info->rollno.empty())
                leaderboard.erase(info->rollno);
            pthread_mutex_unlock(&leaderboardLock);

            info->isAlive = false;
            pthread_mutex_lock(&printMtx);
            outFile << "Client disconnected (timeout): " << info->clientIP << ":" << info->clientPort << endl;
            pthread_mutex_unlock(&printMtx);
            return nullptr;
        }
    }

    return nullptr;
}

// --- Answers Worker ---
void *answersWorker(void *arg)
{
    auto *ctx = (pair<ClientInfo *, string> *)arg;
    ClientInfo *info = ctx->first;
    string answersStr = ctx->second;
    string rollno = info->rollno;
    pthread_mutex_lock(&printMtx);
    outFile << "Answers received for " << info->clientIP << ":" << info->clientPort << endl;
    pthread_mutex_unlock(&printMtx);
    json ansJson;
    try
    {
        ansJson = json::parse(answersStr);

        // retrieve the quiz last sent to this client
        json quizJson;
        {
            pthread_mutex_lock(&quizLock);
            if (lastQuizSent.count(rollno))
            {
                quizJson = lastQuizSent[rollno];
                lastQuizSent.erase(rollno); // remove to prevent reuse
            }
            pthread_mutex_unlock(&quizLock);
        }

        if (quizJson.is_null() || !quizJson.contains("questions"))
        {
            pthread_mutex_lock(&printMtx);
            cerr << "No quiz stored for roll " << rollno << ". Ignoring answers.\n";
            pthread_mutex_unlock(&printMtx);
            return nullptr;
        }

        // compute score
        int score = 0;
        int qnum = 0;
        for (auto &q : quizJson["questions"])
        {
            if (qnum < (int)ansJson["answers"].size())
            {
                string correct = q["a"].get<string>();
                string given = ansJson["answers"][qnum]["your_answer"].get<string>();
                if (!correct.empty() && correct == given)
                    score++;
            }
            qnum++;
        }

        // update leaderboard
        pthread_mutex_lock(&leaderboardLock);
        leaderboard[rollno] += score;
        pthread_mutex_unlock(&leaderboardLock);
        pthread_mutex_lock(&printMtx);
        outFile << "Score updated for " << info->clientIP << ":" << info->clientPort << endl;
        pthread_mutex_unlock(&printMtx);
    }
    catch (...)
    {
        pthread_mutex_lock(&printMtx);
        cerr << "Failed to parse answers JSON for roll " << rollno << "\n";
        pthread_mutex_unlock(&printMtx);
    }

    return nullptr;
}

// clientRecvLoop (the single recv dispatcher per client)
void *clientRecvLoop(void *arg)
{
    ClientInfo *info = (ClientInfo *)arg;
    int sock = info->sock;
    char buffer[8192];

    while (true)
    {
        ssize_t n = recv(sock, buffer, sizeof(buffer) - 1, 0);
        if (n <= 0)
        {
            // disconnected or error
            close(sock);

            pthread_mutex_lock(&leaderboardLock);
            if (!info->rollno.empty())
                leaderboard.erase(info->rollno);
            pthread_mutex_unlock(&leaderboardLock);

            info->isAlive = false;
            pthread_mutex_lock(&printMtx);
            outFile << "Client disconnected: " << info->clientIP << ":" << info->clientPort << endl;
            pthread_mutex_unlock(&printMtx);
            return nullptr;
        }

        buffer[n] = '\0';
        string msg(buffer);

        // trim leading spaces
        if (!msg.empty())
        {
            size_t p = msg.find_first_not_of(" \t\r\n");
            if (p != string::npos)
                msg = msg.substr(p);
        }

        // dispatch by prefix
        if (msg.rfind("$1", 0) == 0)
        {
            // keep-alive response from client
            info->lastSeen = time(nullptr);
        }

        else if (msg.rfind("$2", 0) == 0)
        {
            // leaderboard request from client -> spawn worker
            // duplicate client info for the worker so worker can delete its copy when done
            ClientInfo *dup = new ClientInfo(*info);
            pthread_t t;
            pthread_create(&t, nullptr, leaderboardWorker, dup);
            pthread_detach(t);
        }

        else if (msg.rfind("$3", 0) == 0)
        {
            // quiz request: message format expected: "$3|ROLLNO|GENRE"
            // parse rollno and genre
            size_t p1 = msg.find('|', 2);
            if (p1 == string::npos)
            {
                pthread_mutex_lock(&printMtx);
                cerr << "Invalid $3 message format\n";
                pthread_mutex_unlock(&printMtx);
                continue;
            }

            string roll = msg.substr(2, p1 - 2);
            string genre = msg.substr(p1 + 1);

            // set rollno in client info
            info->rollno = roll;
            info->lastSeen = time(nullptr); // mark alive

            // spawn quiz worker
            auto *ctx = new pair<ClientInfo *, string>(info, genre);
            pthread_t qt;
            pthread_create(&qt, nullptr, quizWorker, ctx);
            pthread_detach(qt);
        }

        else if (msg.rfind("$4", 0) == 0)
        {
            size_t sep = msg.find('|', 2);
            if (sep == string::npos)
            {
                pthread_mutex_lock(&printMtx);
                cerr << "Invalid $4 format\n";
                pthread_mutex_unlock(&printMtx);
                continue;
            }

            string answersStr = msg.substr(sep + 1);

            // spawn worker
            auto *ctx = new pair<ClientInfo *, string>(info, answersStr);
            pthread_t t;
            pthread_create(&t, nullptr, answersWorker, ctx);
            pthread_detach(t);
        }

        else
        {
            // unknown message;
            pthread_mutex_lock(&printMtx);
            cerr << "Unknown message prefix: " << msg << "\n";
            pthread_mutex_unlock(&printMtx);
        }
    }

    return nullptr;
}

// ------------- main ----------------
int main()
{
    curl_global_init(CURL_GLOBAL_ALL);

    int listeningSocket = socket(AF_INET, SOCK_STREAM, 0);
    if (listeningSocket < 0)
    {
        perror("socket");
        return 1;
    }

    int opt = 1;
    setsockopt(listeningSocket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(11042);

    if (bind(listeningSocket, (struct sockaddr *)&addr, sizeof(addr)) < 0)
    {
        perror("Bind failed");
        close(listeningSocket);
        return 1;
    }
    if (listen(listeningSocket, 16) < 0)
    {
        perror("Listen failed");
        close(listeningSocket);
        return 1;
    }

    outFile << "Server running on port 11042...\n";

    while (true)
    {
        sockaddr_in clientAddr;
        socklen_t addrLen = sizeof(clientAddr);

        int clientSock = accept(listeningSocket, (struct sockaddr *)&clientAddr, &addrLen);
        if (clientSock < 0)
        {
            perror("Accept failed");
            continue;
        }

        char clientIP[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &clientAddr.sin_addr, clientIP, sizeof(clientIP));
        int clientPort = ntohs(clientAddr.sin_port);

        pthread_mutex_lock(&printMtx);
        outFile << "Client connected: " << clientIP << ":" << clientPort << endl;
        pthread_mutex_unlock(&printMtx);
        // prepare client info
        ClientInfo *info = new ClientInfo(clientSock, clientIP, clientPort);
        info->lastSeen = time(nullptr);
        info->isAlive = true;

        // start receiver (dispatcher) thread
        pthread_t recvThread;
        pthread_create(&recvThread, nullptr, clientRecvLoop, info);
        pthread_detach(recvThread);

        // start keepalive thread (it will check info->lastSeen)
        pthread_t kaThread;
        pthread_create(&kaThread, nullptr, KeepAliveLoop, info);
        pthread_detach(kaThread);
    }

    curl_global_cleanup();
    close(listeningSocket);
    return 0;
}
