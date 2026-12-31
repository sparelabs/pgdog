#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

static void log_line(const char *env_name, const char *line) {
    const char *path = getenv(env_name);
    if (!path || !*path) {
        return;
    }
    int fd = (int)syscall(SYS_openat, AT_FDCWD, path,
                          O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) {
        return;
    }
    size_t len = strlen(line);
    ssize_t ignored = write(fd, line, len);
    (void)ignored;
    close(fd);
}

__attribute__((constructor)) static void egress_guard_armed(void) {
    char line[96];
    snprintf(line, sizeof(line), "EGRESS_GUARD_ARMED pid=%ld\n", (long)getpid());
    log_line("PROVE_IT_EGRESS_ARMED_LOG", line);
}

static int is_loopback(const struct sockaddr *addr) {
    if (!addr) {
        return 1;
    }
    if (addr->sa_family == AF_UNIX) {
        return 1;
    }
    if (addr->sa_family == AF_INET) {
        const struct sockaddr_in *a = (const struct sockaddr_in *)addr;
        uint32_t ip = ntohl(a->sin_addr.s_addr);
        return (ip >> 24) == 127;
    }
    if (addr->sa_family == AF_INET6) {
        const struct sockaddr_in6 *a = (const struct sockaddr_in6 *)addr;
        const unsigned char *b = (const unsigned char *)&a->sin6_addr;
        static const unsigned char lo[16] = {0, 0, 0, 0, 0, 0, 0, 0,
                                              0, 0, 0, 0, 0, 0, 0, 1};
        if (memcmp(b, lo, 16) == 0) {
            return 1;
        }
        static const unsigned char v4mapped[12] = {0, 0, 0, 0, 0, 0,
                                                   0, 0, 0, 0, 0xff, 0xff};
        if (memcmp(b, v4mapped, 12) == 0 && b[12] == 127) {
            return 1;
        }
        return 0;
    }
    // Only AF_INET/AF_INET6 are treated as external IP egress; other local
    // families (e.g. AF_UNSPEC/AF_NETLINK) fall through as non-cloud.
    return 1;
}

static int is_ip_family(const struct sockaddr *addr) {
    return addr && (addr->sa_family == AF_INET || addr->sa_family == AF_INET6);
}

static void describe_addr(const struct sockaddr *addr, char *host, size_t host_len,
                          int *port) {
    strncpy(host, "?", host_len - 1);
    host[host_len - 1] = '\0';
    *port = 0;
    if (!addr) {
        return;
    }
    if (addr->sa_family == AF_INET) {
        const struct sockaddr_in *a = (const struct sockaddr_in *)addr;
        inet_ntop(AF_INET, &a->sin_addr, host, (socklen_t)host_len);
        *port = ntohs(a->sin_port);
    } else if (addr->sa_family == AF_INET6) {
        const struct sockaddr_in6 *a = (const struct sockaddr_in6 *)addr;
        inet_ntop(AF_INET6, &a->sin6_addr, host, (socklen_t)host_len);
        *port = ntohs(a->sin6_port);
    }
}

int connect(int sockfd, const struct sockaddr *addr, socklen_t addrlen) {
    static int (*real_connect)(int, const struct sockaddr *, socklen_t) = NULL;
    if (!real_connect) {
        real_connect = dlsym(RTLD_NEXT, "connect");
    }
    if (is_ip_family(addr) && !is_loopback(addr)) {
        char host[128];
        int port = 0;
        describe_addr(addr, host, sizeof(host), &port);
        char line[256];
        snprintf(line, sizeof(line),
                 "EGRESS_BLOCKED kind=connect family=%d addr=%s port=%d\n",
                 addr->sa_family, host, port);
        log_line("PROVE_IT_EGRESS_LOG", line);
        errno = ECONNREFUSED;
        return -1;
    }
    return real_connect(sockfd, addr, addrlen);
}

ssize_t sendto(int sockfd, const void *buf, size_t len, int flags,
               const struct sockaddr *dest_addr, socklen_t addrlen) {
    static ssize_t (*real_sendto)(int, const void *, size_t, int,
                                  const struct sockaddr *, socklen_t) = NULL;
    if (!real_sendto) {
        real_sendto = dlsym(RTLD_NEXT, "sendto");
    }
    if (is_ip_family(dest_addr) && !is_loopback(dest_addr)) {
        char host[128];
        int port = 0;
        describe_addr(dest_addr, host, sizeof(host), &port);
        char line[256];
        snprintf(line, sizeof(line),
                 "EGRESS_BLOCKED kind=sendto family=%d addr=%s port=%d\n",
                 dest_addr->sa_family, host, port);
        log_line("PROVE_IT_EGRESS_LOG", line);
        errno = EACCES;
        return -1;
    }
    return real_sendto(sockfd, buf, len, flags, dest_addr, addrlen);
}

ssize_t sendmsg(int sockfd, const struct msghdr *msg, int flags) {
    static ssize_t (*real_sendmsg)(int, const struct msghdr *, int) = NULL;
    if (!real_sendmsg) {
        real_sendmsg = dlsym(RTLD_NEXT, "sendmsg");
    }
    const struct sockaddr *dest = (const struct sockaddr *)msg->msg_name;
    if (is_ip_family(dest) && !is_loopback(dest)) {
        char host[128];
        int port = 0;
        describe_addr(dest, host, sizeof(host), &port);
        char line[256];
        snprintf(line, sizeof(line),
                 "EGRESS_BLOCKED kind=sendmsg family=%d addr=%s port=%d\n",
                 dest->sa_family, host, port);
        log_line("PROVE_IT_EGRESS_LOG", line);
        errno = EACCES;
        return -1;
    }
    return real_sendmsg(sockfd, msg, flags);
}

static int allowed_host(const char *node) {
    if (!node || !*node) {
        return 1;
    }
    if (strcmp(node, "localhost") == 0 || strcmp(node, "ip6-localhost") == 0 ||
        strcmp(node, "::1") == 0) {
        return 1;
    }
    if (strncmp(node, "127.", 4) == 0) {
        return 1;
    }
    return 0;
}

int getaddrinfo(const char *node, const char *service,
                const struct addrinfo *hints, struct addrinfo **res) {
    static int (*real_getaddrinfo)(const char *, const char *,
                                   const struct addrinfo *, struct addrinfo **) =
        NULL;
    if (!real_getaddrinfo) {
        real_getaddrinfo = dlsym(RTLD_NEXT, "getaddrinfo");
    }
    if (!allowed_host(node)) {
        char line[256];
        snprintf(line, sizeof(line),
                 "EGRESS_BLOCKED kind=getaddrinfo host=%s service=%s\n",
                 node, service ? service : "");
        log_line("PROVE_IT_EGRESS_LOG", line);
        return EAI_NONAME;
    }
    return real_getaddrinfo(node, service, hints, res);
}
