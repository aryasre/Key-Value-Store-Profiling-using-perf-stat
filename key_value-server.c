#define _GNU_SOURCE // Needed for SO_PEERCRED on Linux

#include <sys/socket.h>
#include <sys/un.h>
#include <sys/stat.h>
#include <signal.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>   // For threads

#define SOCKET_PATH "/tmp/uds-kv.sock" // Socket file path
#define BACKLOG 10                     // Max pending connections
#define BUF_SIZE 1024                  // Max client message size
#define MAX_CHAR 128                   // Max chars in key and value
#define MAX_SIZE 20                    // Max size of kv pair

typedef struct {
    char key[MAX_CHAR];
    char value[MAX_CHAR];
} kv;

static int count = 0;
static int client_cnt = 0;
static int listen_fd = -1;
kv kv_pair[MAX_SIZE];
pthread_mutex_t kv_lock = PTHREAD_MUTEX_INITIALIZER; // Protect shared data

/*------------------------------------------------
  Error handler
-------------------------------------------------*/
static void die(const char *msg)
{
    perror(msg);
    exit(EXIT_FAILURE);
}

/*------------------------------------------------
  Signal handler
-------------------------------------------------*/
static void on_signal(int sig)
{
    (void)sig;
    exit(0);
}

/*------------------------------------------------
  Get key-value pair
-------------------------------------------------*/
char *get_kv(const char *key)
{
    for (int i = 0; i < count; i++)
    {
        if (strcmp(kv_pair[i].key, key) == 0)
        {
            return kv_pair[i].value;
        }
    }
    return NULL;
}

/*------------------------------------------------
  Set key-value pair
-------------------------------------------------*/
void set_kv(const char *key, const char *value)
{
    for (int i = 0; i < count; i++)
    {
        if (strcmp(kv_pair[i].key, key) == 0)
        {
            strncpy(kv_pair[i].value, value, MAX_CHAR - 1);
            kv_pair[i].value[MAX_CHAR - 1] = '\0';
            return;
        }
    }

    if (count < MAX_SIZE)
    {
        strncpy(kv_pair[count].key, key, MAX_CHAR - 1);
        kv_pair[count].key[MAX_CHAR - 1] = '\0';
        strncpy(kv_pair[count].value, value, MAX_CHAR - 1);
        kv_pair[count].value[MAX_CHAR - 1] = '\0';
        count++;
    }
}

/*------------------------------------------------
  Handle a single client request
-------------------------------------------------*/
void handle_client(int client_fd)
{
    char buf[BUF_SIZE];
    ssize_t n;
    char cmd[16], key[64], value[128];

    while ((n = read(client_fd, buf, sizeof(buf) - 1)) > 0)
    {
        buf[n] = '\0';
        int num = sscanf(buf, "%15s %63s %127[^\n]", cmd, key, value);

        if (num == 3 && strcmp(cmd, "SET") == 0)
        {
            pthread_mutex_lock(&kv_lock);
            set_kv(key, value);
            pthread_mutex_unlock(&kv_lock);
            write(client_fd, "OK\n", 3);
        }
        else if (num == 2 && strcmp(cmd, "GET") == 0)
        {
            pthread_mutex_lock(&kv_lock);
            char *val = get_kv(key);
            pthread_mutex_unlock(&kv_lock);

            if (val)
                dprintf(client_fd, "VALUE %s\n", val);
            else
                write(client_fd, "KEY NOT FOUND\n", 14);
        }
        else if (num == 1 && strcmp(cmd, "EXIT") == 0)
        {
            write(client_fd, "BYE\n", 4);
            break;
        }
        else
        {
            write(client_fd, "ERROR INVALID COMMAND\n", 22);
        }
    }

    close(client_fd);
}

/*------------------------------------------------
  Thread entry point
-------------------------------------------------*/
void *client_thread(void *arg)
{
    int client_fd = *(int *)arg;
    free(arg);
    client_cnt++;
    printf("[server] Client %d connected.\n",client_fd);
    handle_client(client_fd);
    printf("[server] Client %d disconnected.\n",client_fd);
    return NULL;
}

/*------------------------------------------------
  Main server function
-------------------------------------------------*/
int main(void)
{
    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    umask(077);

    listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (listen_fd == -1)
        die("socket(AF_UNIX)");

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, SOCKET_PATH, sizeof(addr.sun_path) - 1);

    unlink(SOCKET_PATH);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) == -1)
        die("bind");

    if (chmod(SOCKET_PATH, 0600) == -1)
        die("chmod(socket)");

    if (listen(listen_fd, BACKLOG) == -1)
        die("listen");

    printf("[server] listening on %s...\n", SOCKET_PATH);

    for (;;)
    {
        int *client_fd = malloc(sizeof(int));
        if (!client_fd)
            die("malloc");

        *client_fd = accept(listen_fd, NULL, NULL);
        if (*client_fd == -1)
        {
            if (errno == EINTR)
                continue;
            die("accept");
        }

        pthread_t tid;
        pthread_create(&tid, NULL, client_thread, client_fd);
        pthread_detach(tid);
    }
}
