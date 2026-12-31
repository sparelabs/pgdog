/* LD_PRELOAD audit of every IPv4/IPv6 destination and host-name lookup.
 * EGRESS_LOG: append-only log. EGRESS_BLOCK=1: non-loopback is refused here. */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static void put(const char *line, int n) {
  const char *p = getenv("EGRESS_LOG");
  if (!p) return;
  int fd = open(p, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd < 0) return;
  if (write(fd, line, n) < 0) {}
  close(fd);
}

/* returns 1 when the call must be refused */
static int audit(const char *fn, const struct sockaddr *a) {
  char ip[INET6_ADDRSTRLEN] = "?", line[256];
  int port, loop, saved = errno;
  if (!a) return 0;
  if (a->sa_family == AF_INET) {
    const struct sockaddr_in *s = (const void *)a;
    inet_ntop(AF_INET, &s->sin_addr, ip, sizeof ip);
    port = ntohs(s->sin_port);
    loop = (ntohl(s->sin_addr.s_addr) >> 24) == 127;
  } else if (a->sa_family == AF_INET6) {
    const struct sockaddr_in6 *s = (const void *)a;
    inet_ntop(AF_INET6, &s->sin6_addr, ip, sizeof ip);
    port = ntohs(s->sin6_port);
    loop = IN6_IS_ADDR_LOOPBACK(&s->sin6_addr) ||
           (IN6_IS_ADDR_V4MAPPED(&s->sin6_addr) && s->sin6_addr.s6_addr[12] == 127);
  } else
    return 0;
  int ok = loop && port != 53;
  int n = snprintf(line, sizeof line, "%s %s %s %d\n", ok ? "LOOPBACK" : "EXTERNAL", fn, ip, port);
  put(line, n);
  errno = saved;
  const char *b = getenv("EGRESS_BLOCK");
  return !ok && b && *b == '1';
}

int connect(int fd, const struct sockaddr *a, socklen_t l) {
  static int (*real)(int, const struct sockaddr *, socklen_t);
  if (!real) real = dlsym(RTLD_NEXT, "connect");
  if (audit("connect", a)) { errno = ENETUNREACH; return -1; }
  return real(fd, a, l);
}
ssize_t sendto(int fd, const void *b, size_t n, int f, const struct sockaddr *a, socklen_t l) {
  static ssize_t (*real)(int, const void *, size_t, int, const struct sockaddr *, socklen_t);
  if (!real) real = dlsym(RTLD_NEXT, "sendto");
  if (audit("sendto", a)) { errno = ENETUNREACH; return -1; }
  return real(fd, b, n, f, a, l);
}
ssize_t sendmsg(int fd, const struct msghdr *m, int f) {
  static ssize_t (*real)(int, const struct msghdr *, int);
  if (!real) real = dlsym(RTLD_NEXT, "sendmsg");
  if (m && audit("sendmsg", m->msg_name)) { errno = ENETUNREACH; return -1; }
  return real(fd, m, f);
}
int sendmmsg(int fd, struct mmsghdr *m, unsigned n, int f) {
  static int (*real)(int, struct mmsghdr *, unsigned, int);
  if (!real) real = dlsym(RTLD_NEXT, "sendmmsg");
  for (unsigned i = 0; i < n; i++)
    if (audit("sendmmsg", m[i].msg_hdr.msg_name)) { errno = ENETUNREACH; return -1; }
  return real(fd, m, n, f);
}
int getaddrinfo(const char *h, const char *s, const struct addrinfo *hi, struct addrinfo **r) {
  static int (*real)(const char *, const char *, const struct addrinfo *, struct addrinfo **);
  unsigned char t[16];
  if (!real) real = dlsym(RTLD_NEXT, "getaddrinfo");
  if (h && inet_pton(AF_INET, h, t) != 1 && inet_pton(AF_INET6, h, t) != 1) {
    char line[320];
    int ok = !strcmp(h, "localhost");
    int n = snprintf(line, sizeof line, "%s getaddrinfo %.200s 0\n", ok ? "LOOPBACK" : "EXTERNAL", h);
    put(line, n);
    const char *b = getenv("EGRESS_BLOCK");
    if (!ok && b && *b == '1') return EAI_AGAIN;
  }
  return real(h, s, hi, r);
}
