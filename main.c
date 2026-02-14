/*
# Copyright 2025 University of Kentucky
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-License-Identifier: Apache-2.0
*/

/*
Please specify the group members here

# Student #1:  Ezekiel Boggs

*/

#include "netinet/in.h"
#include <arpa/inet.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16 + 1 // NOTE: Ask about the null terminator
#define DEFAULT_CLIENT_THREADS 4

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 10000;

/*
 * This structure is used to store per-thread data in the client
 */
typedef struct
{
    // I reordered the struct alignment optimally for fun.
    long long total_rtt; /* Accumulated Round-Trip Time (RTT) for all messages
                            sent and received (in microseconds). */
    long total_messages; /* Total number of messages sent and received. */
    int socket_fd;       /* File descriptor for the client socket connected to the
                              server. */
    float request_rate;  /* Computed request rate (requests per second) based on
                            RTT and total messages. */
} client_thread_data_t;

/*
 * This function runs in a separate client thread to handle communication with
 * the server
 */

void *client_thread_func(void *arg)
{
    client_thread_data_t *data = (client_thread_data_t *)arg;
    char send_buf[MESSAGE_SIZE] = "ABCDEFGHIJKMLNOP";
    /* Send 16-Bytes message every time */
    char recv_buf[MESSAGE_SIZE];
    struct timeval start, end;

    // Initialize fields or else there's problems with the math
    data->total_rtt = 0;
    data->total_messages = 0;
    data->request_rate = 0;

    // Hint 1: register the "connected" client_thread's socket in the its epoll
    // instance Hint 2: use gettimeofday() and "struct timeval start, end" to
    // record timestamp, which can be used to calculated RTT.

    /* TODO:
     * It sends messages to the server, waits for a response using epoll,
     * and measures the round-trip time (RTT) of this request-response.
     */

    // Send message to server, and wait for respone

    // Calculate the RTT
    struct timeval start_time, stop_time;
    long long rtt_us = 0;

    // For loop the amount of requests?
    for (int i = 0; i < num_requests; i++)
    {
        gettimeofday(&start_time, NULL);
        int sent_data = send(data->socket_fd, send_buf, MESSAGE_SIZE, 0);
        if (sent_data < 0 && sent_data != MESSAGE_SIZE)
        {
            perror("Client: Failed to send message");
            close(data->socket_fd);
            exit(EXIT_FAILURE); // Need this per thread if one thread fails
            break;
        }

        int rec_data = recv(data->socket_fd, recv_buf, MESSAGE_SIZE, 0);
        if (rec_data < 0 || rec_data != MESSAGE_SIZE)
        {
            perror("Client: Failed to recieve message from Server");
        }
        else if (strcmp(send_buf, recv_buf) != 0)
        {
            printf("ERROR: Message malformed:\n Sent: %s Receieved %s\n", send_buf, recv_buf);
        }
        else
        {
            // printf("Client: Server Message Receieved: %s\n", recv_buf);
            data->total_messages++;
        }

        gettimeofday(&stop_time, NULL);
        // Convert the seconds measured into micro seconds for precision
        data->total_rtt +=
            (stop_time.tv_sec - start_time.tv_sec) * 1000000LL + (stop_time.tv_usec - start_time.tv_usec);
    }

    close(data->socket_fd); // Close once all requests are sent
    double total_seconds = (double)data->total_rtt / 1000000.0;
    data->request_rate = data->total_messages / total_seconds;

    /* TODO:
     * The function exits after sending and receiving a predefined number of
     * messages (num_requests). It calculates the request rate based on total
     * messages and RTT
     */

    return NULL;
}

/*
 * This function orchestrates multiple client threads to send requests to a
 * server, collect performance data of each threads, and compute aggregated
 * metrics of all threads.
 */

void run_client()
{
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    // Set the socket address
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(server_port);

    // Assign address to server_addr by converting the char * to a binary form
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) < 1)
    {
        perror("ERROR: inet_pton failed");
        exit(EXIT_FAILURE);
    }

    /* TODO:
     * Create sockets and epoll instances for client threads
     * and connect these sockets of client threads to the server
     */

    // Hint: use thread_data to save the created socket and epoll instance for
    // each thread You will pass the thread_data to pthread_create() as below

    for (int i = 0; i < num_client_threads; i++)
    {

        // Create Client Socket Instance
        thread_data[i].socket_fd = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (thread_data[i].socket_fd == -1)
        {
            perror("Client: Failed to create socket for thread");
            close(thread_data[i].socket_fd);
        }

        if (connect(thread_data[i].socket_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0)
        {
            perror("Client: Thread socket connection failed");
            close(thread_data[i].socket_fd);
        }
        else
        {
            printf("Client: Connection successful.\n");
        }

        // Create the thread once the socket is created
        pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]);
    }

    /* TODO:
     * Wait for client threads to complete and aggregate metrics of all client
     * threads
     */

    long collective_rtt = 0;
    long collective_messages = 0;
    float total_request_rate = 0;

    // Each thread finishes executing
    for (int i = 0; i < num_client_threads; i++)
    {
        if (pthread_join(threads[i], NULL) != 0)
        {
            perror("Client: pthread_join");
        }
        // Close out each client socket upon successful thread termination.
        close(thread_data[i].socket_fd);

        // Pull thread data after closing
        collective_rtt += thread_data[i].total_rtt;
        collective_messages += thread_data[i].total_messages;
        total_request_rate += thread_data[i].request_rate;

        printf("Average RTT of thread %d: %lld us\n", i, thread_data[i].total_rtt / thread_data[i].total_messages);
        printf("Total Request Rate of thread %d: %0.0f messages/s\n", i, thread_data[i].request_rate);
    }

    printf("\n=== Performance of All Threads ===\n");
    printf("Average RTT of all threads: %ld us\n", collective_rtt / collective_messages);
    printf("Total Request Rate:     %.2f msg/s\n", total_request_rate);

    // Aggregate the metrics of each thread
    // TODO:  Ask about per-thread rtt or collective rtt

    /*    printf("Average RTT: %lld us\n", collective_rtt / collective_messages);
        printf("Total Request Rate: %f messages/s\n",
               thread_data[0].request_rate); // find how many messages per microsecond
                */
}

void run_server()
{

    /* TODO:
     * Server creates listening socket and epoll instance.
     * Server registers the listening socket to epoll
     */

    int server_fd, epoll_fd, client_fd = -1;
    struct sockaddr_in address;
    socklen_t address_length = sizeof(address);
    struct epoll_event event, events[MAX_EVENTS];

    int opt = 1;
    printf("Establishing Server...\n");
    // Establish the server and create listen socket
    if ((server_fd = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP)) < 0)
    {
        perror("ERROR: socket failed to init");
        exit(EXIT_FAILURE);
    }

    /* Found out this wasn't needed.
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR | SO_REUSEPORT, &opt, sizeof(opt)))
    {
        perror("ERROR: setsockopt");
        exit(EXIT_FAILURE);
    }
    */

    // Create address struct to bind address to socket
    address.sin_family = AF_INET; // I assume this adapts the address to a standard format
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(server_port);

    // Bind socket to address
    if (bind(server_fd, (struct sockaddr *)&address, sizeof(struct sockaddr)) < 0)
    {
        perror("ERROR: bind failed");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    else
    {
        printf("Socket Binding successful.\n");
    }

    // Begin listening
    if (listen(server_fd, MAX_EVENTS) < 0)
    {
        perror("ERROR: listen failed");
        close(server_fd);
        exit(EXIT_FAILURE);
    }
    else
    {
        printf("Listening on port: %d\n", server_port);
    }

    // store the fd of the client for later use

    // Create Epoll instance
    if ((epoll_fd = epoll_create1(0)) == -1)
    {
        perror("epoll_create1");
        close(server_fd);
        exit(EXIT_FAILURE);
    }
    event.events = EPOLLIN;
    event.data.fd = server_fd;

    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_fd, &event) == -1)
    {
        perror("epoll_ctl failed: server");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    /* Server's run-to-completion event loop */
    int num_events;

    // Add client_fd to epoll_ctl
    printf("Server running.\n");
    while (1)
    {

        /* TODO:
         * Server uses epoll to handle connection establishment with clients
         * or receive the message from clients and echo the message back
         */

        num_events = epoll_wait(epoll_fd, events, MAX_EVENTS, -1); // unlimited time to make connection
        if (num_events < 0)
        {
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < num_events; i++)
        {
            if (events[i].data.fd == server_fd)
            {
                // Accept connection and register it with the epoll instance
                client_fd = accept(server_fd, (struct sockaddr *)&address, &address_length);
                if (client_fd < 0)
                {
                    perror("ERROR: Connection Accept Failed");
                    continue;
                }
                else
                {
                    printf("Server: Connection Accepted\n");
                }
                // create an event for the current client connection and register it within the epoll instance
                struct epoll_event client_event;
                client_event.events = EPOLLIN;
                client_event.data.fd = client_fd;
                if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &client_event) == -1)
                {
                    perror("ERROR: epoll_ctl failed");
                    close(client_fd);
                }
                else
                {
                    printf("Server: Successfully added client_fd to epoll\n");
                }
            }
            else
            {
                // Receieve data from client
                char message_buf[MESSAGE_SIZE];
                ssize_t data = recv(events[i].data.fd, message_buf, MESSAGE_SIZE, 0);
                if (data > 0)
                {
                    printf("Server: Client Message Receieved: %s \n", message_buf);
                    // Am i missing something in this error handling?
                    if (send(events[i].data.fd, message_buf, data, 0) < 0)
                    {
                        perror("ERROR: Send to client failed");
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, events[i].data.fd, NULL);
                        close(events[i].data.fd);
                    }
                    else
                    {
                        // Send the data back to client
                        printf("Server: Message Sent Back to Client: %s \n", message_buf);
                    }
                }
                else
                {
                    if (data < 0)
                    {
                        perror("ERROR: recv failed");
                    }
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, events[i].data.fd, NULL);
                    close(events[i].data.fd);
                }
            }
        }
    }
}

int main(int argc, char *argv[])
{
    if (argc > 1 && strcmp(argv[1], "server") == 0)
    {
        if (argc > 2)
            server_ip = argv[2];
        if (argc > 3)
            server_port = atoi(argv[3]);

        run_server();
    }
    else if (argc > 1 && strcmp(argv[1], "client") == 0)
    {
        if (argc > 2)
            server_ip = argv[2];
        if (argc > 3)
            server_port = atoi(argv[3]);
        if (argc > 4)
            num_client_threads = atoi(argv[4]);
        if (argc > 5)
            num_requests = atoi(argv[5]);

        run_client();
    }
    else
    {
        printf("Usage: %s <server|client> [server_ip server_port "
               "num_client_threads num_requests]\n",
               argv[0]);
    }

    return 0;
}
