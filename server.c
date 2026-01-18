// server.c — TCP сервер, принимающий соединения от клиентов и выводящий полученные строки с метаинформацией
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <errno.h>
#include <stdbool.h>
#include <signal.h>

#define PORT 5555
#define MAX_CLIENTS 10
#define BUFFER_SIZE 1024

// Структура клиента
typedef struct 
{
    int nSocket;
    struct sockaddr_in addr;
    bool bActive;
} ClientInfo;

int nServerFD = 0;
ClientInfo Clients[MAX_CLIENTS];

// Функция удаления клиента из массива
void RemoveClient(int i) 
{
    if (Clients[i].bActive) 
    {
        close(Clients[i].nSocket);
        Clients[i].nSocket = 0;
        Clients[i].bActive = false;
    }
}

// Функция добавления клиента в массив
bool AddClient(int new_socket, struct sockaddr_in* client_addr) 
{
    // Проход по массиву и поиск неактивного элемента
    for (int i = 0; i < MAX_CLIENTS; i++) 
    {
        if (!Clients[i].bActive) 
        {
            Clients[i].nSocket = new_socket;
            Clients[i].addr = *client_addr;
            Clients[i].bActive = true;
            return true;
        }
    }

    return false;
}

void handle_sigint(int sig) {
    printf("\nЗавершение сервера...\n");

    // TODO: здесь можно было бы добавить оповещение клиентов
    // о заверешении работы сервера. Но для этого нужен еще один поток
    // на клиентской части, что не соответствует условиям задания.
   
    close(nServerFD);  
    exit(0);
}

int main() {
    signal(SIGINT, handle_sigint);
    
    int nMaxFD = 0;
    int nActivity = 0;
    struct sockaddr_in ServerSockaddr;
    fd_set ReadFDs;
    char cBuffer[BUFFER_SIZE];
    time_t start_time = time(NULL);

    // Инициализация клиентов
    for (int i = 0; i < MAX_CLIENTS; i++) {
        Clients[i].nSocket = 0;
        Clients[i].bActive = false;
    }

    // Создание серверного сокета
    if ((nServerFD = socket(AF_INET, SOCK_STREAM, 0)) == 0) 
    {
        perror("socket failed");
        exit(EXIT_FAILURE);
    }

    // Настройка адреса сервера
    ServerSockaddr.sin_family = AF_INET;
    ServerSockaddr.sin_addr.s_addr = INADDR_ANY;
    ServerSockaddr.sin_port = htons(PORT);

    int opt = 1;
    if (setsockopt(nServerFD, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) 
    {
        perror("setsockopt failed");
        exit(EXIT_FAILURE);
    }

    // Привязка сокета к порту
    if (bind(nServerFD, (struct sockaddr *)&ServerSockaddr, sizeof(ServerSockaddr)) < 0) 
    {
        perror("bind failed");
        exit(EXIT_FAILURE);
    }

    // Переход в режим прослушивания
    if (listen(nServerFD, 3) < 0) 
    {
        perror("listen");
        exit(EXIT_FAILURE);
    }

    printf("Server started on port %d\n", PORT);

    while (1) 
    {
        FD_ZERO(&ReadFDs);
        FD_SET(nServerFD, &ReadFDs);
        nMaxFD = nServerFD;

        // Добавление клиентских сокетов
        for (int i = 0; i < MAX_CLIENTS; i++)
        {
            if (Clients[i].bActive)
            {
                FD_SET(Clients[i].nSocket, &ReadFDs);
                if (Clients[i].nSocket > nMaxFD)
                {
                    nMaxFD = Clients[i].nSocket;
                }
            }
        }

        // Блокирующий вызов select
        nActivity = select(nMaxFD + 1, &ReadFDs, NULL, NULL, NULL);
        if ((nActivity < 0) && (errno != EINTR)) 
        {
            perror("select error");
            break;
        }

        // Обработка нового входящего соединения
        if (FD_ISSET(nServerFD, &ReadFDs)) {
            struct sockaddr_in ClientAddr;
            socklen_t ClientAddrLen = sizeof(ClientAddr);
            int nClientFD = accept(nServerFD, (struct sockaddr*)&ClientAddr, &ClientAddrLen);

            if (nClientFD < 0) {
                perror("Ошибка обработки входящего соединения");
                continue;
            }
           
            if (AddClient(nClientFD, &ClientAddr))
            {
                printf("Новое соединение: %s:%d\n",
                    inet_ntoa(ClientAddr.sin_addr), ntohs(ClientAddr.sin_port));
            }
            else
            {
                const char* error_message = "Connection rejected: server full.\n";
                send(nClientFD, error_message, strlen(error_message), 0);
                close(nClientFD);
                printf("Лимит клиентов превышен, соединение <%s:%d> отклонено\n",
                    inet_ntoa(ClientAddr.sin_addr), ntohs(ClientAddr.sin_port));
            }
        }

        // Обработка сообщений от клиентов
        for (int i = 0; i < MAX_CLIENTS; i++) 
        {
        
            if (Clients[i].bActive && FD_ISSET(Clients[i].nSocket, &ReadFDs))
            {
              
                memset(cBuffer, 0, BUFFER_SIZE);
                // Чтение данных от клиента
                int nReadBufSize = read(Clients[i].nSocket, cBuffer, BUFFER_SIZE - 1);
                if (nReadBufSize <= 0) 
                {
                    printf("Клиент %s:%d закрыл соединение.\n",
                        inet_ntoa(Clients[i].addr.sin_addr), ntohs(Clients[i].addr.sin_port));
                    RemoveClient(i);

                }
                else 
                {
                    cBuffer[nReadBufSize] = '\0';
                    char timeStr[100];
                    time_t now = time(NULL);
                    struct tm* tm_info = localtime(&now);
                    strftime(timeStr, sizeof(timeStr), "%Y-%m-%d %H:%M:%S", tm_info);

                    printf("<%ld><%s><%s><%d><%s>\n",
                        now - start_time,
                        timeStr,
                        inet_ntoa(Clients[i].addr.sin_addr),
                        ntohs(Clients[i].addr.sin_port),
                        cBuffer);
                    
                }
              
            } 
           
        }
    }

    return 0;
}
