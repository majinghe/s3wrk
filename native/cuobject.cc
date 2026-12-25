#include "cuobject.h"

#include <cuobjclient.h>

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <string>
#include <sys/mman.h>

struct s3wrk_cuobj_client {
    CUObjOps_t ops{};
    cuObjClient sdk{ops, CUOBJ_PROTO_RDMA_DC_V1};
    std::mutex mutex;
};

struct s3wrk_cuobj_window {
    s3wrk_cuobj_client *client;
    size_t size;
    uint8_t *data;
    char *token;
    bool release_failed;
};

static void set_err(char *err, size_t err_len, const std::string &message) {
    if (!err || err_len == 0) {
        return;
    }
    std::strncpy(err, message.c_str(), err_len - 1);
    err[err_len - 1] = '\0';
}

static int check(cuObjErr_t status, const char *operation, char *err, size_t err_len) {
    if (status == CU_OBJ_SUCCESS) {
        return 0;
    }
    set_err(err, err_len,
            std::string(operation) + " failed with cuObject status " +
                std::to_string(static_cast<int>(status)));
    return -1;
}

extern "C" int s3wrk_cuobj_client_open(s3wrk_cuobj_client **out, char *err, size_t err_len) {
    if (!out) {
        set_err(err, err_len, "missing cuObject client output");
        return -1;
    }
    *out = nullptr;
    try {
        *out = new s3wrk_cuobj_client();
        return 0;
    } catch (const std::exception &ex) {
        set_err(err, err_len, std::string("cuObject client open failed: ") + ex.what());
        return -1;
    } catch (...) {
        set_err(err, err_len, "cuObject client open failed");
        return -1;
    }
}

extern "C" void s3wrk_cuobj_client_close(s3wrk_cuobj_client *client) {
    delete client;
}

extern "C" int s3wrk_cuobj_register(s3wrk_cuobj_client *client, size_t size,
                                    s3wrk_cuobj_window **out, char *err, size_t err_len) {
    if (!out) {
        set_err(err, err_len, "missing cuObject window output");
        return -1;
    }
    *out = nullptr;
    if (!client) {
        set_err(err, err_len, "missing cuObject client");
        return -1;
    }
    if (size == 0) {
        set_err(err, err_len, "invalid cuObject registration length");
        return -1;
    }
    void *mapping = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mapping == MAP_FAILED) {
        set_err(err, err_len, std::string("mmap host memory failed: ") + std::strerror(errno));
        return -1;
    }
    auto *window = new (std::nothrow) s3wrk_cuobj_window{
        client, size, static_cast<uint8_t *>(mapping), nullptr, false};
    if (!window) {
        munmap(mapping, size);
        set_err(err, err_len, "could not allocate cuObject window");
        return -1;
    }
    try {
        std::lock_guard<std::mutex> lock(client->mutex);
        if (check(client->sdk.cuMemObjGetDescriptor(window->data, window->size),
                  "register host memory", err, err_len) != 0) {
            munmap(window->data, window->size);
            delete window;
            return -1;
        }
    } catch (const std::exception &ex) {
        munmap(window->data, window->size);
        delete window;
        set_err(err, err_len, std::string("register host memory failed: ") + ex.what());
        return -1;
    } catch (...) {
        munmap(window->data, window->size);
        delete window;
        set_err(err, err_len, "register host memory failed");
        return -1;
    }
    *out = window;
    return 0;
}

extern "C" void s3wrk_cuobj_window_close(s3wrk_cuobj_window *window) {
    if (!window) {
        return;
    }
    // An active token or a failed release must keep the mapping registered.
    if (window->token || window->release_failed) {
        return;
    }
    try {
        std::lock_guard<std::mutex> lock(window->client->mutex);
        if (window->client->sdk.cuMemObjPutDescriptor(window->data) == CU_OBJ_SUCCESS) {
            munmap(window->data, window->size);
            delete window;
            return;
        }
    } catch (...) {
        // The SDK did not confirm deregistration.
    }
    // Leak the mapping rather than unmap memory the NIC may still use.
}

extern "C" uint8_t *s3wrk_cuobj_data(s3wrk_cuobj_window *window, size_t *len) {
    if (!window) {
        if (len) {
            *len = 0;
        }
        return nullptr;
    }
    if (len) {
        *len = window->size;
    }
    return window->data;
}

extern "C" int s3wrk_cuobj_acquire(s3wrk_cuobj_window *window, size_t length, int for_get,
                                   const char **token, size_t *token_len, char *err,
                                   size_t err_len) {
    if (token) {
        *token = nullptr;
    }
    if (token_len) {
        *token_len = 0;
    }
    if (!window) {
        set_err(err, err_len, "missing cuObject window");
        return -1;
    }
    if (window->token || window->release_failed || length == 0 || length > window->size) {
        set_err(err, err_len, "invalid cuObject token request");
        return -1;
    }
    try {
        std::lock_guard<std::mutex> lock(window->client->mutex);
        if (check(window->client->sdk.cuMemObjGetRDMAToken(
                      window->data, length, 0, for_get ? CUOBJ_GET : CUOBJ_PUT, &window->token),
                  "acquire token", err, err_len) != 0) {
            window->token = nullptr;
            return -1;
        }
    } catch (const std::exception &ex) {
        window->token = nullptr;
        set_err(err, err_len, std::string("acquire token failed: ") + ex.what());
        return -1;
    } catch (...) {
        window->token = nullptr;
        set_err(err, err_len, "acquire token failed");
        return -1;
    }
    if (!window->token || !*window->token) {
        window->token = nullptr;
        set_err(err, err_len, "cuObject returned an empty token");
        return -1;
    }
    if (token) {
        *token = window->token;
    }
    if (token_len) {
        *token_len = std::strlen(window->token);
    }
    return 0;
}

extern "C" int s3wrk_cuobj_has_token(s3wrk_cuobj_window *window) {
    return window && window->token ? 1 : 0;
}

extern "C" int s3wrk_cuobj_release(s3wrk_cuobj_window *window, char *err, size_t err_len) {
    if (!window) {
        set_err(err, err_len, "missing cuObject window");
        return -1;
    }
    if (window->release_failed) {
        set_err(err, err_len, "previous cuObject token release failed");
        return -1;
    }
    if (!window->token) {
        return 0;
    }
    char *token = window->token;
    window->token = nullptr;
    window->release_failed = true;
    try {
        std::lock_guard<std::mutex> lock(window->client->mutex);
        // The SDK may consume the string even when it reports a failure.
        if (check(window->client->sdk.cuMemObjPutRDMAToken(token), "release token", err,
                  err_len) != 0) {
            return -1;
        }
    } catch (const std::exception &ex) {
        set_err(err, err_len, std::string("release token failed: ") + ex.what());
        return -1;
    } catch (...) {
        set_err(err, err_len, "release token failed");
        return -1;
    }
    window->release_failed = false;
    return 0;
}
