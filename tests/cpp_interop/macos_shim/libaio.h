// Minimal header-only libaio type definitions used ONLY on macOS so upstream
// `FASTER/cc/src/environment/file_linux.h` parses without modifying upstream
// FASTER sources. On Linux, native `<libaio.h>` and `file_linux.cc` are used.
#pragma once

#include <cstddef>
#include <cstdint>
#include <ctime>

extern "C" {

typedef struct io_context* io_context_t;

struct iocb {
  void* data;
  unsigned key;
  unsigned aio_reserved1;
  short aio_lio_opcode;
  short aio_reqprio;
  int aio_fildes;
  union {
    struct {
      void* buf;
      unsigned long nbytes;
      long long offset;
    } c;
  } u;
};

struct io_event {
  void* data;
  struct iocb* obj;
  long res;
  long res2;
};

typedef void (*io_callback_t)(io_context_t ctx, struct iocb* iocb, long res, long res2);

inline int io_setup(int, io_context_t* ctxp) {
  if (ctxp) *ctxp = nullptr;
  return -1;
}
inline int io_destroy(io_context_t) { return 0; }
inline void io_prep_pread(struct iocb* cb, int fd, void* buf, size_t count, long long offset) {
  cb->aio_fildes = fd;
  cb->u.c.buf = buf;
  cb->u.c.nbytes = count;
  cb->u.c.offset = offset;
}
inline void io_prep_pwrite(struct iocb* cb, int fd, void* buf, size_t count, long long offset) {
  cb->aio_fildes = fd;
  cb->u.c.buf = buf;
  cb->u.c.nbytes = count;
  cb->u.c.offset = offset;
}
inline void io_set_callback(struct iocb* cb, io_callback_t fn) {
  cb->data = reinterpret_cast<void*>(fn);
}
inline int io_submit(io_context_t, long, struct iocb**) { return -1; }
inline int io_getevents(io_context_t, long, long, struct io_event*, struct timespec*) { return 0; }

}  // extern "C"
