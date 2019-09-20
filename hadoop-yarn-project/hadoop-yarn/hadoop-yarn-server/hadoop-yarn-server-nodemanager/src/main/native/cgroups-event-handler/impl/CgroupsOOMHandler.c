#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <jni.h>
#include <libgen.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <sys/eventfd.h>

#include "org_apache_hadoop_yarn_server_nodemanager_containermanager_CgroupsOOMHandler.h"

int efd = -1;
int oom_control_fd = -1;
int event_control_fd = -1;


void close_cgroup_event() {
  if (efd >= 0)
    close(efd);
  if (event_control_fd >= 0)
    close(event_control_fd);
  if (oom_control_fd >= 0)
    close(oom_control_fd);
}

JNIEXPORT jint JNICALL Java_org_apache_hadoop_yarn_server_nodemanager_containermanager_CgroupsOOMHandler_00024MonitoringThread_registerCgroupEvent (JNIEnv *env, jobject obj, jstring pathStr) {

  int ret = -1;
  char line[LINE_MAX];
  char event_control_path[PATH_MAX];
  char * path = (char *)(*env)->GetStringUTFChars(env, pathStr, 0);
  if (path == NULL) {
    fprintf(stderr,"Path to cgroup memory.oom_control is null.");
    goto out;
  }

  oom_control_fd = open(path, O_RDONLY);
  if (oom_control_fd == -1) {
    fprintf(stderr, "Cannot open %s: %s\n", path, strerror(errno));
    goto out;
  }

  ret = snprintf(event_control_path, PATH_MAX, "%s/cgroup.event_control",
      dirname(path));
  if (ret >= PATH_MAX) {
    fprintf(stderr, "Path to cgroup.event_control is too long\n");
    goto out;
  }

  event_control_fd = open(event_control_path, O_WRONLY);
  if (event_control_fd == -1) {
    fprintf(stderr, "Cannot open %s: %s\n", event_control_path, strerror(errno));
    goto out;
  }

  efd = eventfd(0, 0);
  if (efd == -1) {
    perror("eventfd() failed");
    goto out;
  }

  ret = snprintf(line, LINE_MAX, "%d %d", efd, oom_control_fd);
  if (ret >= LINE_MAX) {
    fputs("Arguments string is too long\n", stderr);
    goto out;
  }
  ret = write(event_control_fd, line, strlen(line) + 1);
  if (ret == -1) {
    perror("Cannot write to cgroup.event_control");
    goto out;
  }

  close(event_control_fd);
  event_control_fd = -1;
  close(oom_control_fd);
  oom_control_fd = -1;

  return 0;
out:
  close_cgroup_event();
  return -1;
}

JNIEXPORT jint JNICALL Java_org_apache_hadoop_yarn_server_nodemanager_containermanager_CgroupsOOMHandler_00024MonitoringThread_catchCgroupEvent (JNIEnv *env, jobject obj) {
  uint64_t result;
  int ret = -1;
  while(1) {
    ret = read(efd, &result, sizeof(uint64_t));
    if (ret == sizeof(uint64_t)) {
      return 0;
    } else if (ret == -1 && errno == EINTR) {
      continue;
    } else {
      fprintf(stderr, "read from eventfd failed, return value:%d, errno:%d", ret, errno);
      close(efd);
      return -1;
    }
  }

  /*
  ret = access(event_control_path, W_OK);
  if ((ret == -1) && (errno == ENOENT)) {
      if (errno == ENOENT)
          puts("The cgroup seems to have removed.");
      else
          perror("cgroup.event_control is not accessible any more");
  }
  */
}
