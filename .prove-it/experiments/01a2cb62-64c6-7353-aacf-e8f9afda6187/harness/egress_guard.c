/* LD_PRELOAD egress audit guard for the prove-it pool-conservation experiment.
 * Logs any AF_INET/AF_INET6 connect() attempt to PROVE_IT_EGRESS_LOG.
 * Clean and negative-control mock-pool tests must leave this log empty.
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int connect(int fd, const struct sockaddr *addr, socklen_t len) {
    static int (*real_connect)(int, const struct sockaddr *, socklen_t) = NULL;
    if (!real_connect) {
        real_connect = dlsym(RTLD_NEXT, "connect");
    }

    if (addr && (addr->sa_family == AF_INET || addr->sa_family == AF_INET6)) {
        const char *path = getenv("PROVE_IT_EGRESS_LOG");
        if (path && *path) {
            char ip[INET6_ADDRSTRLEN] = "unknown";
            int port = 0;
            if (addr->sa_family == AF_INET) {
                const struct sockaddr_in *in = (const struct sockaddr_in *)addr;
                inet_ntop(AF_INET, &in->sin_addr, ip, sizeof(ip));
                port = ntohs(in->sin_port);
            } else {
                const struct sockaddr_in6 *in6 = (const struct sockaddr_in6 *)addr;
                inet_ntop(AF_INET6, &in6->sin6_addr, ip, sizeof(ip));
                port = ntohs(in6->sin6_port);
            }
            int out = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
            if (out >= 0) {
                char line[256];
                int n = snprintf(line, sizeof(line),
                                 "connect af=%d addr=%s port=%d\n",
                                 addr->sa_family, ip, port);
                if (n > 0) {
                    ssize_t ignored = write(out, line, (size_t)n);
                    (void)ignored;
                }
                close(out);
            }
        }
    }

    if (!real_connect) {
        return -1;
    }
    return real_connect(fd, addr, len);
}
