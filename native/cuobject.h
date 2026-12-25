#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct s3wrk_cuobj_client s3wrk_cuobj_client;
typedef struct s3wrk_cuobj_window s3wrk_cuobj_window;

/* Open the NVIDIA cuObject client SDK. Host memory only; no GPU is required. */
int s3wrk_cuobj_client_open(s3wrk_cuobj_client **out, char *err, size_t err_len);
void s3wrk_cuobj_client_close(s3wrk_cuobj_client *client);

/* mmap `size` bytes of host memory and register them with cuMemObjGetDescriptor. */
int s3wrk_cuobj_register(s3wrk_cuobj_client *client, size_t size,
                         s3wrk_cuobj_window **out, char *err, size_t err_len);

/* Drop the window. An active or uncertain token keeps the mapping alive. */
void s3wrk_cuobj_window_close(s3wrk_cuobj_window *window);

uint8_t *s3wrk_cuobj_data(s3wrk_cuobj_window *window, size_t *len);

/* Mint x-amz-rdma-token for the first `length` bytes. `for_get` selects CUOBJ_GET. */
int s3wrk_cuobj_acquire(s3wrk_cuobj_window *window, size_t length, int for_get,
                        const char **token, size_t *token_len, char *err,
                        size_t err_len);

int s3wrk_cuobj_has_token(s3wrk_cuobj_window *window);

/* Release the token after confirmed completion or proof that DMA never started. */
int s3wrk_cuobj_release(s3wrk_cuobj_window *window, char *err, size_t err_len);

#ifdef __cplusplus
}
#endif
