/*
* @file client.c
* TCP клиент
*/
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <stdbool.h>
#include <signal.h>

#define BUFFER_SIZE 1024
// Размер очереди сообщений
#define QUEUE_SIZE 10

// Глобальный флаг для управления завершением работы потоков
volatile sig_atomic_t connected = 1;

// Структура для управления очередью сообщений
typedef struct {
    char cMsgBuf[QUEUE_SIZE][BUFFER_SIZE];
    // Следующий элемент
    int nFlink;
    // Предыдущий элемент
    int nBlink;
    // Количество сообщений в очереди
    int nCount;
    pthread_mutex_t BufMutex; 
    pthread_cond_t BufCond; 
} MessageQueue;

MessageQueue gMsgQueue;

int nSocketFD;

/**
* Обработка сигнала завершения работы клиента
* @param[in] nSig сигнал
*/
void handle_sigint(int nSig) 
{
    printf("\nКлиент завершает работу по сигналу SIGINT\n");
    connected = 0;
    close(nSocketFD);
    pthread_cond_broadcast(&gMsgQueue.BufCond); // Разбудить потоки
}

/**
* Инициализация очереди
* @param[in] pMsgQueue указатель на структуру
*/
void initQueue(MessageQueue* pMsgQueue)
{
    pMsgQueue->nFlink = 0;
    pMsgQueue->nBlink = 0;
    pMsgQueue->nCount = 0;
    pthread_mutex_init(&pMsgQueue->BufMutex, NULL);
    pthread_cond_init(&pMsgQueue->BufCond, NULL);
}

/**
* Функция добавление сообщения в очередь
* @param[in] pMsgQueue указатель на структуру
* @param[in] pMsg добавляемое в очередь сообщение
*/
void enqueue(MessageQueue* pMsgQueue, const char* pMsg) 
{
    pthread_mutex_lock(&pMsgQueue->BufMutex);

    while (pMsgQueue->nCount == QUEUE_SIZE && connected) 
    {
        fprintf(stderr, "Очередь переполнена! Ожидание освобождения места.\n");
        pthread_cond_wait(&pMsgQueue->BufCond, &pMsgQueue->BufMutex);
    }

    strncpy(pMsgQueue->cMsgBuf[pMsgQueue->nBlink], pMsg, BUFFER_SIZE);
    pMsgQueue->nBlink = (pMsgQueue->nBlink + 1) % QUEUE_SIZE;
    pMsgQueue->nCount++;

    // Пробуждение всех потоков
    pthread_cond_broadcast(&pMsgQueue->BufCond); 
    pthread_mutex_unlock(&pMsgQueue->BufMutex);
}

/**
* Функция извлечения сообщения из очереди
* @param[in] pMsgQueue указатель на структуру
* @param[out] pOutMsg добавляемое в очередь сообщение
* @return Результат извлечения из очереди
*/
bool dequeue(MessageQueue* pMsgQueue, char* pOutMsg) 
{
    pthread_mutex_lock(&pMsgQueue->BufMutex);

    while (pMsgQueue->nCount == 0 && connected) 
    {
        pthread_cond_wait(&pMsgQueue->BufCond, &pMsgQueue->BufMutex);
    }
    
    // Если сервер недоступен, 
    // необходимо снять блокировку,
    // извлекать сообщение из очереди не нужно
    if (!connected) 
    {
        pthread_mutex_unlock(&pMsgQueue->BufMutex);
        return false;
    }

    strncpy(pOutMsg, pMsgQueue->cMsgBuf[pMsgQueue->nFlink], BUFFER_SIZE);
    pMsgQueue->nFlink = (pMsgQueue->nFlink + 1) % QUEUE_SIZE;
    pMsgQueue->nCount--;

    pthread_mutex_unlock(&pMsgQueue->BufMutex);
    return true;
}

// Поток 1 — получает строку от пользователя
void *InputThread(void *arg) 
{
    printf("Вводите строку: ");

    while (connected)
    {
        char cInputBuf[BUFFER_SIZE];
        if (fgets(cInputBuf, BUFFER_SIZE, stdin) == NULL)
        {
            if (feof(stdin)) 
{
                printf("EOF получен. Завершение.\n");
                break;
            }
            else 
            {
                perror("Ошибка ввода.\n");
                continue;
            }
        }
            
        if (strlen(cInputBuf) == 0)
        {
            fprintf(stderr, "Ошибка: пустая строка не может быть добавлена в очередь.\n");
            continue;
        }

        // Удаление символа новой строки
        cInputBuf[strcspn(cInputBuf, "\n")] = 0;

    
        enqueue(&gMsgQueue, cInputBuf);
    }

    return NULL;
}

// Поток 2 — валидирует и отправляет данные
void *WorkerThread(void *arg) 
{
    while (connected)
    {
        char cLocalBuf[BUFFER_SIZE];
     
        if (!dequeue(&gMsgQueue, cLocalBuf))
            break;

        int nLocalBufLen = strlen(cLocalBuf);
        // Проверка, что в строке содержатся цифры с буквами
        bool bLetter = false;
        bool bDigit = false;
        bool bAnother = false;
        for (size_t i = 0; i < nLocalBufLen; ++i)
        {
        
            // Проверка, что символ является буквой
            if (!bLetter && isalpha(cLocalBuf[i])) 
            {
                bLetter = true;
            }
            // Проверка, что символ является цифрой
            else if (!bDigit && isdigit(cLocalBuf[i])) 
            {
                bDigit = true;
            }
            else if (!isalpha(cLocalBuf[i]) && !isdigit(cLocalBuf[i]))
            {
    
                // Если встретился иной символ, проверять следующие не нужно
                bAnother = true;
                break;
            }

        }
        
        if (bAnother || !bDigit || !bLetter) 
        {
            if (bAnother)
            {
                fprintf(stderr, "Ошибка: строка не должна содержать иных символов!\n");
              
            } 
            else if (!bDigit) 
            {
                fprintf(stderr, "Ошибка: строка не должна содержать только буквы!\n");
            }
            else
            {
                fprintf(stderr, "Ошибка: строка не должна содержать только цифры!\n");
            }

            continue;
        }

        // Преобразование цифр в буквы
        char cResultBuf[BUFFER_SIZE];
        int nConvertedCount = 0;
        int nCurPos = 0;
        for (size_t i = 0; i < nLocalBufLen; ++i)
        {
            // Если символ являетя буквой, сохранение как есть
            if (isalpha(cLocalBuf[i]))
            {
                cResultBuf[nCurPos++] = cLocalBuf[i];
                continue;
            }
           
            int nCurNum = cLocalBuf[i] - '0';

            if (nCurNum >= 1 && nCurNum <= 9) 
            {
                cResultBuf[nCurPos++] = 'a' + nCurNum - 1;
                nConvertedCount++;
            } 
            else 
            {
                // Ноль сохраняется без изменений
                cResultBuf[nCurPos++] = cLocalBuf[i];
            }
        }
        
        

        // Запись количества измененных байт в конец строки
        cResultBuf[nCurPos++] = '0' + nConvertedCount;  
        cResultBuf[nCurPos] = '\0';
  
        // Отправка на сервер
        int nBytesSent = 0;
        int nTotalSent = 0;
        int nResBufLen = strlen(cResultBuf);
        while (nTotalSent < nResBufLen)
        {
            nBytesSent = send(nSocketFD, cResultBuf + nTotalSent, nResBufLen - nTotalSent, 0);
            if (nBytesSent < 0)
            {
                perror("send");
                fprintf(stderr, "Ошибка: соединение с сервером потеряно.\n");
                connected = 0;
                close(nSocketFD);
                pthread_cond_broadcast(&gMsgQueue.BufCond);
                break;
            }
            nTotalSent += nBytesSent;
        }
    }

    return NULL;
}

int main(int argc, char *argv[]) 
{
    // Обработка завершения Ctrl+C
    signal(SIGINT, handle_sigint);
    // Игнорируем SIGPIPE, чтобы send() возвращал ошибку вместо завершения процесса
    signal(SIGPIPE, SIG_IGN);

    if (argc != 3) 
    {
        fprintf(stderr, "Использование: %s <server_ip> <port>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    const char *cServerAddr = argv[1];
    int nServerPort = atoi(argv[2]);

    struct sockaddr_in serv_addr;

    // Создание сокета
    if ((nSocketFD = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        perror("Ошибка создания сокета (socket).\n");
        exit(EXIT_FAILURE);
    }

    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(nServerPort);

    // Преобразование IP
    if (inet_pton(AF_INET, cServerAddr, &serv_addr.sin_addr) <= 0) {
        perror("Ошибка преобразования IP-адреса (inet_pton).\n");
        exit(EXIT_FAILURE);
    }

    // Подключение к серверу
    if (connect(nSocketFD, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("Ошибка подключения (connect).\n");
        exit(EXIT_FAILURE);
    }

    printf("Подключено к %s:%d\n", cServerAddr, nServerPort);
   
    initQueue(&gMsgQueue);


    // Запуск потоков
    pthread_t input_thread;
    pthread_t worker_thread;
    if (pthread_create(&input_thread, NULL, InputThread, NULL) != 0)
    {
        perror("Ошибка при создании потока для ввода.\n");
        exit(EXIT_FAILURE);
    }

    if (pthread_create(&worker_thread, NULL, WorkerThread, NULL) != 0)
    {
        perror("Ошибка при создании потока обработки данных.\n");
        exit(EXIT_FAILURE);
    }

    // Ожидание завершения потока обработки
    if (pthread_join(worker_thread, NULL) != 0)
    {
        perror("Ошибка при ожидании завершения потока обработки данных.\n");
    }
    
    connected = 0;

    pthread_cond_broadcast(&gMsgQueue.BufCond); // Разбудить InputThread

    if (pthread_join(input_thread, NULL) != 0)
    {
        perror("Ошибка при ожидании завершения потока ввода.\n");
    }

    // Освобождение ресурсов
    pthread_mutex_destroy(&gMsgQueue.BufMutex);
    pthread_cond_destroy(&gMsgQueue.BufCond);    

    close(nSocketFD);
    return 0;
}
