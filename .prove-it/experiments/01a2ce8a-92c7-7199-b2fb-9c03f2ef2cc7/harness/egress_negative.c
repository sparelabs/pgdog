#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        printf("EXTERNAL_SIM socket_failed errno=%d\n", errno);
        return 1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(443);
    inet_pton(AF_INET, "203.0.113.10", &addr.sin_addr);
    errno = 0;
    int rc = connect(fd, (struct sockaddr *)&addr, sizeof(addr));
    int connect_errno = (rc == 0) ? 0 : errno;
    close(fd);

    struct addrinfo *res = NULL;
    int gi = getaddrinfo("storage.googleapis.com", "443", NULL, &res);
    if (res) {
        freeaddrinfo(res);
    }
    printf("EXTERNAL_SIM connect_rc=%d connect_errno=%d getaddrinfo_rc=%d\n",
           rc, connect_errno, gi);
    return 0;
}
