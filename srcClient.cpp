#include <bits/stdc++.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <pthread.h>
#include <nlohmann/json.hpp>

using namespace std;
using json = nlohmann::json;

int clientSocket;
pthread_mutex_t sendLock = PTHREAD_MUTEX_INITIALIZER;
bool exitAfterLeaderboard = false;

// helper: receive full message
string recvAll(int sock)
{
    string data;
    char buffer[4096];
    int bytesRead;
    while ((bytesRead = recv(sock, buffer, sizeof(buffer), 0)) > 0)
    {
        data.append(buffer, bytesRead);
        if (bytesRead < sizeof(buffer))
            break; // assume end
    }
    return data;
}

// -------- QUIZ HANDLER THREAD ----------
void *quizHandler(void *arg)
{
    string raw = *(string *)arg;
    // delete (string *)arg; // free memory

    try
    {
        json quizJson = json::parse(raw.substr(2));
        json answers = json::array();
        int qnum = 0;
        cout << "------QUIZ------" << endl;
        for (auto &q : quizJson["questions"])
        {
            cout << q["q"].get<string>() << "\n";
            for (auto &opt : q["options"])
                cout << "   " << opt.get<string>() << "\n";

            char response = '$';
            while (response != 'A' && response != 'B' && response != 'C' && response != 'D')
            {
                cout << "Enter your response: ";
                cin >> response;
                if (response != 'A' && response != 'B' && response != 'C' && response != 'D')
                    cout << "INVALID response, try again!\n";
            }

            answers.push_back({{"qnum", qnum},
                               {"your_answer", string(1, response)},
                               {"correct_answer", q["a"]}});
            qnum++;
        }

        // send answers back
        json ansPayload = {{"answers", answers}};
        string ansStr = "$4|" + ansPayload.dump();
        pthread_mutex_lock(&sendLock);
        send(clientSocket, ansStr.c_str(), ansStr.size(), 0);
        pthread_mutex_unlock(&sendLock);

        cout << "Quiz over – final scores available" << endl;
        string demand;
        cout << "Do you want Leaderboard?" << endl;
        cin >> demand;

        if(demand == "YES")
        {
            string payload = "$2";
            pthread_mutex_lock(&sendLock);
            send(clientSocket, payload.c_str(), payload.size(), 0);
            pthread_mutex_unlock(&sendLock);
        }
    }

    catch (...)
    {
        cerr << "Failed to parse quiz JSON.\n";
        cout << raw << endl;
    }

    return nullptr;
}

// -------- LEADERBOARD HANDLER THREAD ----------
void *leaderboardHandler(void *arg)
{
    string raw = *(string *)arg;
    // delete (string *)arg;

    try
    {
        json lbJson = json::parse(raw.substr(2));
        cout << "\n--- Leaderboard ---\n";
        for (auto &entry : lbJson["leaderboard"])
        {
            cout << entry["rollno"].get<string>()
                 << " : " << entry["score"].get<int>() << "\n";
        }
        cout << "-------------------\n";
        exitAfterLeaderboard = true;
    }
    catch (...)
    {
        cerr << "Failed to parse leaderboard JSON.\n";
        cout << raw << endl;
    }

    return nullptr;
}

// -------- RECEIVER THREAD --------------
void *receiverThread(void *arg)
{
    while (true)
    {
        string raw = recvAll(clientSocket);
        if (raw.empty())
        {
            cerr << "Server closed connection.\n";
            exit(0);
        }

        if (raw.rfind("$1", 0) == 0)
        {
            // keep alive
            // cout << "\n[Keep Alive] responding...\n";
            pthread_mutex_lock(&sendLock);
            string ack = "$1_ACK";
            send(clientSocket, ack.c_str(), ack.size(), 0);
            pthread_mutex_unlock(&sendLock);
        }
        else if (raw.rfind("$2", 0) == 0)
        {
            // spawn leaderboard handler
            pthread_t lbThread;
            string *lbData = new string(raw);
            pthread_create(&lbThread, nullptr, leaderboardHandler, lbData);
            pthread_detach(lbThread);
        }
        else if (raw.rfind("$3", 0) == 0)
        {
            // spawn quiz handler
            pthread_t quizThread;
            string *quizData = new string(raw);
            pthread_create(&quizThread, nullptr, quizHandler, quizData);
            pthread_detach(quizThread);
        }

        else
        {
            cout << "\n[Unknown Message] " << raw << "\n";
        }

        if (exitAfterLeaderboard)
        {
            cout << "\nLeaderboard received. Closing connection...\n";
            close(clientSocket);
            exit(0); // terminate the client
        }
    }

    return nullptr;
}

int main()
{
    clientSocket = socket(AF_INET, SOCK_STREAM, 0);
    if (clientSocket < 0)
    {
        perror("Socket creation failed");
        return -1;
    }

    sockaddr_in serverAddress{};
    serverAddress.sin_family = AF_INET;
    serverAddress.sin_port = htons(11042);
    inet_pton(AF_INET, "192.168.50.111", &serverAddress.sin_addr);

    if (connect(clientSocket, (struct sockaddr *)&serverAddress, sizeof(serverAddress)) < 0)
    {
        perror("Connection failed");
        return -1;
    }

    // start receiver thread
    pthread_t recvThread;
    pthread_create(&recvThread, nullptr, receiverThread, nullptr);

    // user info
    string rollno, genre, demand;
    cout << "Enter your roll number: ";
    cin >> rollno;
    cin.ignore();
    cout << "Enter quiz genre: ";
    getline(cin, genre);

    string payload = "$3" + rollno + "|" + genre;
    pthread_mutex_lock(&sendLock);
    send(clientSocket, payload.c_str(), payload.size(), 0);
    pthread_mutex_unlock(&sendLock);

    // keep main thread alive
    pthread_join(recvThread, nullptr);
    
    close(clientSocket);
    return 0;
}
