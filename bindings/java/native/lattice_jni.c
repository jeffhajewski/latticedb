/*
 * LatticeDB Java bindings - JNI bridge.
 *
 * Wraps the stable C API (include/lattice.h) for the io.latticedb Java
 * package. Mirrors the Go cgo bridge (bindings/go/internal/cgo) in behavior:
 * same ownership rules, same error propagation, same value conversions.
 */

#include <jni.h>
#include <string.h>
#include <stdlib.h>
#include <stdint.h>

#include "lattice.h"

/* ------------------------------------------------------------------ */
/* Cached JNI references                                               */
/* ------------------------------------------------------------------ */

static jclass CLS_LATTICE_EXCEPTION = NULL;
static jmethodID MID_LATTICE_INIT = NULL;
static jclass CLS_QUERY_EXCEPTION = NULL;
static jmethodID MID_QUERY_EXCEPTION_INIT = NULL;
static jclass CLS_STRING = NULL;
static jmethodID MID_GET_BYTES_UTF8 = NULL;
static jmethodID MID_STRING_NEW_UTF8 = NULL;
static jclass CLS_ARRAYLIST = NULL;
static jmethodID MID_ARRAYLIST_INIT = NULL;
static jmethodID MID_ARRAYLIST_ADD = NULL;
static jclass CLS_LINKED_HASH_MAP = NULL;
static jmethodID MID_LHM_INIT = NULL;
static jmethodID MID_LHM_PUT = NULL;
static jclass CLS_BOOL = NULL;
static jmethodID MID_BOOL_INIT = NULL;
static jmethodID MID_BOOL_VALUE = NULL;
static jclass CLS_LONG = NULL;
static jmethodID MID_LONG_INIT = NULL;
static jclass CLS_DOUBLE = NULL;
static jmethodID MID_DOUBLE_INIT = NULL;
static jclass CLS_FLOAT = NULL;
static jclass CLS_INTEGER = NULL;
static jmethodID MID_INT_INIT = NULL;
static jclass CLS_NUMBER = NULL;
static jclass CLS_SHORT = NULL;
static jclass CLS_BYTE = NULL;
static jclass CLS_ATOMIC_INTEGER = NULL;
static jclass CLS_ATOMIC_LONG = NULL;
static jclass CLS_BIG_INTEGER = NULL;
static jmethodID MID_BIG_INTEGER_LONG_VALUE_EXACT = NULL;
static jmethodID MID_NUMBER_DOUBLE_VALUE = NULL;
static jmethodID MID_NUMBER_LONG_VALUE = NULL;
static jclass CLS_BYTE_ARRAY = NULL;
static jclass CLS_FLOAT_ARRAY = NULL;
static jclass CLS_LIST = NULL;
static jclass CLS_COLLECTION = NULL;
static jmethodID MID_COLLECTION_ITERATOR = NULL;
static jclass CLS_ITERATOR = NULL;
static jmethodID MID_ITERATOR_HAS_NEXT = NULL;
static jmethodID MID_ITERATOR_NEXT = NULL;
static jclass CLS_MAP = NULL;
static jmethodID MID_MAP_ENTRY_SET = NULL;
static jclass CLS_MAP_ENTRY = NULL;
static jmethodID MID_MAP_ENTRY_GET_KEY = NULL;
static jmethodID MID_MAP_ENTRY_GET_VALUE = NULL;
static jclass CLS_OBJECT = NULL;
static jclass CLS_SPAN = NULL;
static jmethodID MID_SPAN_INIT = NULL;
static jmethodID MID_SPAN_BLOB_ID = NULL;
static jmethodID MID_SPAN_OFFSET = NULL;
static jmethodID MID_SPAN_LENGTH = NULL;

static void init_cache(JNIEnv *env) {
    if (CLS_LATTICE_EXCEPTION != NULL) {
        return;
    }
    jclass le = (*env)->FindClass(env, "io/latticedb/LatticeException");
    if (le == NULL) return;
    CLS_LATTICE_EXCEPTION = (*env)->NewGlobalRef(env, le);
    MID_LATTICE_INIT = (*env)->GetMethodID(env, le, "<init>", "(ILjava/lang/String;)V");

    jclass qe = (*env)->FindClass(env, "io/latticedb/QueryException");
    if (qe == NULL) return;
    CLS_QUERY_EXCEPTION = (*env)->NewGlobalRef(env, qe);
    MID_QUERY_EXCEPTION_INIT = (*env)->GetMethodID(env, qe, "<init>",
        "(IILjava/lang/String;Ljava/lang/String;ZIII)V");

    jclass str = (*env)->FindClass(env, "java/lang/String");
    if (str == NULL) return;
    CLS_STRING = (*env)->NewGlobalRef(env, str);
    MID_GET_BYTES_UTF8 = (*env)->GetMethodID(env, str, "getBytes",
        "(Ljava/lang/String;)[B");
    MID_STRING_NEW_UTF8 = (*env)->GetMethodID(env, str, "<init>",
        "([BLjava/lang/String;)V");

    jclass al = (*env)->FindClass(env, "java/util/ArrayList");
    if (al == NULL) return;
    CLS_ARRAYLIST = (*env)->NewGlobalRef(env, al);
    MID_ARRAYLIST_INIT = (*env)->GetMethodID(env, al, "<init>", "(I)V");
    MID_ARRAYLIST_ADD = (*env)->GetMethodID(env, al, "add", "(Ljava/lang/Object;)Z");

    jclass lhm = (*env)->FindClass(env, "java/util/LinkedHashMap");
    if (lhm == NULL) return;
    CLS_LINKED_HASH_MAP = (*env)->NewGlobalRef(env, lhm);
    MID_LHM_INIT = (*env)->GetMethodID(env, lhm, "<init>", "()V");
    MID_LHM_PUT = (*env)->GetMethodID(env, lhm, "put",
        "(Ljava/lang/Object;Ljava/lang/Object;)Ljava/lang/Object;");

#define CACHE_BOX(cls_var, mid_var, name, sig)                              \
    do {                                                                    \
        jclass c = (*env)->FindClass(env, name);                            \
        if (c == NULL) return;                                              \
        cls_var = (*env)->NewGlobalRef(env, c);                             \
        mid_var = (*env)->GetMethodID(env, c, "<init>", sig);               \
    } while (0)
    CACHE_BOX(CLS_BOOL, MID_BOOL_INIT, "java/lang/Boolean", "(Z)V");
    CACHE_BOX(CLS_LONG, MID_LONG_INIT, "java/lang/Long", "(J)V");
    CACHE_BOX(CLS_DOUBLE, MID_DOUBLE_INIT, "java/lang/Double", "(D)V");
    CACHE_BOX(CLS_INTEGER, MID_INT_INIT, "java/lang/Integer", "(I)V");
#undef CACHE_BOX

#define CACHE_CLASS(cls_var, name)                                        \
    do {                                                                   \
        jclass c = (*env)->FindClass(env, name);                            \
        if (c == NULL) return;                                              \
        cls_var = (*env)->NewGlobalRef(env, c);                             \
    } while (0)
    CACHE_CLASS(CLS_FLOAT, "java/lang/Float");
    CACHE_CLASS(CLS_NUMBER, "java/lang/Number");
    CACHE_CLASS(CLS_SHORT, "java/lang/Short");
    CACHE_CLASS(CLS_BYTE, "java/lang/Byte");
    CACHE_CLASS(CLS_ATOMIC_INTEGER, "java/util/concurrent/atomic/AtomicInteger");
    CACHE_CLASS(CLS_ATOMIC_LONG, "java/util/concurrent/atomic/AtomicLong");
    CACHE_CLASS(CLS_BIG_INTEGER, "java/math/BigInteger");
    CACHE_CLASS(CLS_BYTE_ARRAY, "[B");
    CACHE_CLASS(CLS_FLOAT_ARRAY, "[F");
    CACHE_CLASS(CLS_LIST, "java/util/List");
    CACHE_CLASS(CLS_COLLECTION, "java/util/Collection");
    CACHE_CLASS(CLS_ITERATOR, "java/util/Iterator");
    CACHE_CLASS(CLS_MAP, "java/util/Map");
    CACHE_CLASS(CLS_MAP_ENTRY, "java/util/Map$Entry");
    CACHE_CLASS(CLS_OBJECT, "java/lang/Object");
#undef CACHE_CLASS

    MID_BOOL_VALUE = (*env)->GetMethodID(env, CLS_BOOL, "booleanValue", "()Z");
    MID_NUMBER_DOUBLE_VALUE = (*env)->GetMethodID(env, CLS_NUMBER,
        "doubleValue", "()D");
    MID_NUMBER_LONG_VALUE = (*env)->GetMethodID(env, CLS_NUMBER,
        "longValue", "()J");
    MID_BIG_INTEGER_LONG_VALUE_EXACT = (*env)->GetMethodID(env, CLS_BIG_INTEGER,
        "longValueExact", "()J");
    MID_COLLECTION_ITERATOR = (*env)->GetMethodID(env, CLS_COLLECTION,
        "iterator", "()Ljava/util/Iterator;");
    MID_ITERATOR_HAS_NEXT = (*env)->GetMethodID(env, CLS_ITERATOR,
        "hasNext", "()Z");
    MID_ITERATOR_NEXT = (*env)->GetMethodID(env, CLS_ITERATOR,
        "next", "()Ljava/lang/Object;");
    MID_MAP_ENTRY_SET = (*env)->GetMethodID(env, CLS_MAP, "entrySet",
        "()Ljava/util/Set;");
    MID_MAP_ENTRY_GET_KEY = (*env)->GetMethodID(env, CLS_MAP_ENTRY,
        "getKey", "()Ljava/lang/Object;");
    MID_MAP_ENTRY_GET_VALUE = (*env)->GetMethodID(env, CLS_MAP_ENTRY,
        "getValue", "()Ljava/lang/Object;");

    jclass sp = (*env)->FindClass(env, "io/latticedb/Span");
    if (sp == NULL) return;
    CLS_SPAN = (*env)->NewGlobalRef(env, sp);
    MID_SPAN_INIT = (*env)->GetMethodID(env, sp, "<init>", "(JJJ)V");
    MID_SPAN_BLOB_ID = (*env)->GetMethodID(env, sp, "blobId", "()J");
    MID_SPAN_OFFSET = (*env)->GetMethodID(env, sp, "offset", "()J");
    MID_SPAN_LENGTH = (*env)->GetMethodID(env, sp, "length", "()J");
}

JNIEXPORT jint JNICALL JNI_OnLoad(JavaVM *vm, void *reserved) {
    (void)reserved;
    JNIEnv *env = NULL;
    if ((*vm)->GetEnv(vm, (void **)&env, JNI_VERSION_1_8) != JNI_OK) {
        return JNI_ERR;
    }
    init_cache(env);
    if ((*env)->ExceptionCheck(env)) {
        return JNI_ERR;
    }
    return JNI_VERSION_1_8;
}

/* Throw LatticeException(code, message). Always returns a default value
 * suitable for the caller's return type after use. */
static void throw_lattice(JNIEnv *env, lattice_error code) {
    const char *msg = lattice_error_message(code);
    jstring jmsg = (*env)->NewStringUTF(env, msg ? msg : "");
    jobject ex = (*env)->NewObject(env, CLS_LATTICE_EXCEPTION, MID_LATTICE_INIT,
                                   (jint)code, jmsg);
    if (ex != NULL) (*env)->Throw(env, ex);
    if (jmsg != NULL) (*env)->DeleteLocalRef(env, jmsg);
}

static int check(JNIEnv *env, lattice_error code) {
    if (code != LATTICE_OK) {
        throw_lattice(env, code);
        return 0;
    }
    return 1;
}

static jstring utf8_to_jstring(JNIEnv *env, const char *ptr, size_t len);

/* Build and throw a QueryException from the prepared-query diagnostics.
 * `rc` is the code the failing call returned. When the query carries no
 * diagnostics (a finished transaction, say) the message falls back to the
 * code's own text rather than an empty string. Text goes through
 * utf8_to_jstring: NewStringUTF expects modified UTF-8 and mangles characters
 * outside the BMP. */
static void throw_query_error(JNIEnv *env, lattice_query *q, lattice_error rc) {
    jint stage = (jint)lattice_query_last_error_stage(q);
    const char *msg = lattice_query_last_error_message(q);
    const char *diag = lattice_query_last_error_code(q);
    if (msg == NULL || msg[0] == '\0') msg = lattice_error_message(rc);
    jint code = (jint)rc;
    jboolean has_loc = lattice_query_last_error_has_location(q) ? JNI_TRUE : JNI_FALSE;
    jint line = (jint)lattice_query_last_error_line(q);
    jint column = (jint)lattice_query_last_error_column(q);
    jint length = (jint)lattice_query_last_error_length(q);
    jstring jmsg = utf8_to_jstring(env, msg ? msg : "", msg ? strlen(msg) : 0);
    jstring jdiag = diag ? utf8_to_jstring(env, diag, strlen(diag)) : NULL;
    jobject ex = (*env)->NewObject(env, CLS_QUERY_EXCEPTION, MID_QUERY_EXCEPTION_INIT,
        code, stage, jmsg, jdiag, has_loc, line, column, length);
    if (ex != NULL) (*env)->Throw(env, ex);
    if (jmsg) (*env)->DeleteLocalRef(env, jmsg);
    if (jdiag) (*env)->DeleteLocalRef(env, jdiag);
}

static void throw_packed_query_error(JNIEnv *env, lattice_packed_result *packed,
                                     lattice_error rc) {
    if (packed != NULL) {
        jint stage = (jint)lattice_packed_result_error_stage(packed);
        const char *msg = lattice_packed_result_error_message(packed);
        const char *diag = lattice_packed_result_error_code(packed);
        if (stage != (jint)LATTICE_QUERY_STAGE_NONE || msg != NULL || diag != NULL) {
            if (msg == NULL || msg[0] == '\0') msg = lattice_error_message(rc);
            uint32_t line = 0, column = 0, length = 0;
            jboolean has_loc = lattice_packed_result_error_has_location(
                packed, &line, &column, &length) ? JNI_TRUE : JNI_FALSE;
            jstring jmsg = utf8_to_jstring(env, msg ? msg : "", msg ? strlen(msg) : 0);
            jstring jdiag = diag ? utf8_to_jstring(env, diag, strlen(diag)) : NULL;
            jobject ex = (*env)->NewObject(env, CLS_QUERY_EXCEPTION, MID_QUERY_EXCEPTION_INIT,
                (jint)rc, stage, jmsg, jdiag, has_loc,
                (jint)line, (jint)column, (jint)length);
            if (ex != NULL) (*env)->Throw(env, ex);
            if (jmsg) (*env)->DeleteLocalRef(env, jmsg);
            if (jdiag) (*env)->DeleteLocalRef(env, jdiag);
            return;
        }
    }
    throw_lattice(env, rc);
}

/* ------------------------------------------------------------------ */
/* UTF-8 string helpers                                                */
/* ------------------------------------------------------------------ */

/* Convert a jstring to a NUL-terminated UTF-8 buffer (malloc'd).
 * Returns NULL (with an exception pending) on failure.
 * The returned length excludes the NUL terminator. */
static char *jstring_to_utf8(JNIEnv *env, jstring str, size_t *out_len) {
    *out_len = 0;
    if (str == NULL) return NULL;
    jstring charset = (*env)->NewStringUTF(env, "UTF-8");
    if (charset == NULL) return NULL;
    jbyteArray bytes = (jbyteArray)(*env)->CallObjectMethod(env, str,
                                                            MID_GET_BYTES_UTF8,
                                                            charset);
    (*env)->DeleteLocalRef(env, charset);
    if (bytes == NULL || (*env)->ExceptionCheck(env)) return NULL;
    jsize len = (*env)->GetArrayLength(env, bytes);
    char *buf = (char *)malloc((size_t)len + 1);
    if (buf == NULL) {
        (*env)->DeleteLocalRef(env, bytes);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (len > 0) {
        (*env)->GetByteArrayRegion(env, bytes, 0, len, (jbyte *)buf);
    }
    buf[len] = '\0';
    (*env)->DeleteLocalRef(env, bytes);
    *out_len = (size_t)len;
    return buf;
}

/* Convert a UTF-8 buffer to a jstring without going through modified UTF-8. */
static jstring utf8_to_jstring(JNIEnv *env, const char *ptr, size_t len) {
    if (ptr == NULL) return NULL;
    jbyteArray bytes = (*env)->NewByteArray(env, (jsize)len);
    if (bytes == NULL) return NULL;
    if (len > 0) {
        (*env)->SetByteArrayRegion(env, bytes, 0, (jsize)len, (const jbyte *)ptr);
    }
    jstring charset = (*env)->NewStringUTF(env, "UTF-8");
    jstring result = (jstring)(*env)->NewObject(env, CLS_STRING,
                                                MID_STRING_NEW_UTF8, bytes, charset);
    (*env)->DeleteLocalRef(env, charset);
    (*env)->DeleteLocalRef(env, bytes);
    return result;
}

/* ------------------------------------------------------------------ */
/* Value conversion: Java Object -> lattice_value tree                 */
/*                                                                     */
/* Values passed to the native layer are borrowed for the call, so we   */
/* build a self-contained tree with malloc and free it after the call.  */
/* ------------------------------------------------------------------ */

static int fill_value_inner(JNIEnv *env, lattice_value *dst, jobject value);

/* Give each recursive conversion its own local-reference frame. Large nested
 * collections would otherwise retain several JNI class/object references per
 * element until the native entry point returned. */
static int fill_value(JNIEnv *env, lattice_value *dst, jobject value) {
    memset(dst, 0, sizeof(*dst));
    if ((*env)->PushLocalFrame(env, 24) < 0) return 0;
    int ok = fill_value_inner(env, dst, value);
    (*env)->PopLocalFrame(env, NULL);
    return ok;
}

static void free_value_tree(lattice_value *v);

static void free_list(lattice_list *list) {
    if (list == NULL) return;
    for (size_t i = 0; i < list->len; i++) free_value_tree(&list->items[i]);
    free(list->items);
    free(list);
}

static void free_map(lattice_map *map) {
    if (map == NULL) return;
    for (size_t i = 0; i < map->len; i++) {
        free((void *)map->entries[i].key);
        free_value_tree(&map->entries[i].value);
    }
    free(map->entries);
    free(map);
}

static void free_value_tree(lattice_value *v) {
    if (v == NULL) return;
    switch (v->type) {
        case LATTICE_VALUE_STRING: free((void *)v->data.string_val.ptr); break;
        case LATTICE_VALUE_BYTES:  free((void *)v->data.bytes_val.ptr); break;
        case LATTICE_VALUE_VECTOR: free((void *)v->data.vector_val.ptr); break;
        case LATTICE_VALUE_LIST:   free_list(v->data.list_val); break;
        case LATTICE_VALUE_MAP:    free_map(v->data.map_val); break;
        default: break;
    }
}

static int fill_string(JNIEnv *env, lattice_value *dst, jstring str) {
    memset(dst, 0, sizeof(*dst));
    size_t len = 0;
    char *buf = jstring_to_utf8(env, str, &len);
    if (buf == NULL && !(*env)->ExceptionCheck(env)) {
        /* null string maps to empty */
    }
    if ((*env)->ExceptionCheck(env)) { free(buf); return 0; }
    dst->type = LATTICE_VALUE_STRING;
    dst->data.string_val.ptr = buf;
    dst->data.string_val.len = buf ? len : 0;
    return 1;
}

static int fill_value_inner(JNIEnv *env, lattice_value *dst, jobject value) {
    if (value == NULL) {
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_NULL;
        return 1;
    }

    /* Boolean */
    if ((*env)->IsInstanceOf(env, value, CLS_BOOL)) {
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_BOOL;
        dst->data.bool_val = (*env)->CallBooleanMethod(env, value, MID_BOOL_VALUE);
        return 1;
    }

    /* Numbers: integral types -> INT, floating types -> FLOAT */
    if ((*env)->IsInstanceOf(env, value, CLS_NUMBER)) {
        memset(dst, 0, sizeof(*dst));
        /* Only the fixed-width integer types are INT. Anything else, such
         * as BigDecimal, goes through doubleValue(): longValue() would drop
         * the fraction of 1.5. A BigInteger must fit in 64 bits. */
        if ((*env)->IsInstanceOf(env, value, CLS_BIG_INTEGER)) {
            dst->type = LATTICE_VALUE_INT;
            dst->data.int_val = (*env)->CallLongMethod(env, value,
                                                        MID_BIG_INTEGER_LONG_VALUE_EXACT);
            return (*env)->ExceptionCheck(env) ? 0 : 1;
        }
        if ((*env)->IsInstanceOf(env, value, CLS_LONG) ||
            (*env)->IsInstanceOf(env, value, CLS_INTEGER) ||
            (*env)->IsInstanceOf(env, value, CLS_SHORT) ||
            (*env)->IsInstanceOf(env, value, CLS_BYTE) ||
            (*env)->IsInstanceOf(env, value, CLS_ATOMIC_INTEGER) ||
            (*env)->IsInstanceOf(env, value, CLS_ATOMIC_LONG)) {
            dst->type = LATTICE_VALUE_INT;
            dst->data.int_val = (*env)->CallLongMethod(env, value,
                                                        MID_NUMBER_LONG_VALUE);
        } else {
            dst->type = LATTICE_VALUE_FLOAT;
            dst->data.float_val = (*env)->CallDoubleMethod(env, value,
                                                            MID_NUMBER_DOUBLE_VALUE);
        }
        return 1;
    }

    /* String */
    if ((*env)->IsInstanceOf(env, value, CLS_STRING)) {
        return fill_string(env, dst, (jstring)value);
    }

    /* byte[] -> BYTES */
    if ((*env)->IsInstanceOf(env, value, CLS_BYTE_ARRAY)) {
        jbyteArray arr = (jbyteArray)value;
        jsize len = (*env)->GetArrayLength(env, arr);
        uint8_t *buf = NULL;
        if (len > 0) {
            buf = (uint8_t *)malloc((size_t)len);
            if (buf == NULL) { throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY); return 0; }
            (*env)->GetByteArrayRegion(env, arr, 0, len, (jbyte *)buf);
        }
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_BYTES;
        dst->data.bytes_val.ptr = buf;
        dst->data.bytes_val.len = (size_t)(len > 0 ? len : 0);
        return 1;
    }

    /* float[] -> VECTOR */
    if ((*env)->IsInstanceOf(env, value, CLS_FLOAT_ARRAY)) {
        jfloatArray arr = (jfloatArray)value;
        jsize len = (*env)->GetArrayLength(env, arr);
        float *buf = NULL;
        if (len > 0) {
            buf = (float *)malloc(sizeof(float) * (size_t)len);
            if (buf == NULL) { throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY); return 0; }
            (*env)->GetFloatArrayRegion(env, arr, 0, len, buf);
        }
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_VECTOR;
        dst->data.vector_val.ptr = buf;
        dst->data.vector_val.dimensions = (uint32_t)(len > 0 ? len : 0);
        return 1;
    }

    /* io.latticedb.Span -> SPAN */
    if ((*env)->IsInstanceOf(env, value, CLS_SPAN)) {
        jlong blob_id = (*env)->CallLongMethod(env, value, MID_SPAN_BLOB_ID);
        jlong off = (*env)->CallLongMethod(env, value, MID_SPAN_OFFSET);
        jlong len = (*env)->CallLongMethod(env, value, MID_SPAN_LENGTH);
        if ((*env)->ExceptionCheck(env)) return 0;
        if (off < 0 || off > 0xFFFFFFFFLL || len < 0 || len > 0xFFFFFFFFLL) {
            throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
            return 0;
        }
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_SPAN;
        dst->data.span_val.blob_id = (uint64_t)blob_id;
        dst->data.span_val.offset = (uint32_t)off;
        dst->data.span_val.length = (uint32_t)len;
        return 1;
    }

    /* java.util.List -> LIST */
    if ((*env)->IsInstanceOf(env, value, CLS_LIST)) {
        jobject iter = (*env)->CallObjectMethod(env, value, MID_COLLECTION_ITERATOR);
        if ((*env)->ExceptionCheck(env) || iter == NULL) return 0;

        lattice_list *list = (lattice_list *)calloc(1, sizeof(lattice_list));
        if (list == NULL) {
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return 0;
        }
        size_t cap = 8;
        list->items = (lattice_value *)calloc(cap, sizeof(lattice_value));
        if (list->items == NULL) {
            free(list);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return 0;
        }
        while ((*env)->CallBooleanMethod(env, iter, MID_ITERATOR_HAS_NEXT)) {
            if ((*env)->ExceptionCheck(env)) {
                free_list(list);
                return 0;
            }
            jobject item = (*env)->CallObjectMethod(env, iter, MID_ITERATOR_NEXT);
            if ((*env)->ExceptionCheck(env)) {
                if (item != NULL) (*env)->DeleteLocalRef(env, item);
                free_list(list);
                return 0;
            }
            if (list->len == cap) {
                size_t old_cap = cap;
                cap *= 2;
                lattice_value *grown = (lattice_value *)
                    realloc(list->items, cap * sizeof(lattice_value));
                if (grown == NULL) {
                    if (item != NULL) (*env)->DeleteLocalRef(env, item);
                    free_list(list);
                    throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
                    return 0;
                }
                memset(grown + old_cap, 0, (cap - old_cap) * sizeof(lattice_value));
                list->items = grown;
            }
            if (!fill_value(env, &list->items[list->len], item)) {
                if (item != NULL) (*env)->DeleteLocalRef(env, item);
                free_value_tree(&list->items[list->len]);
                free_list(list);
                return 0;
            }
            list->len++;
            if (item != NULL) (*env)->DeleteLocalRef(env, item);
        }
        if ((*env)->ExceptionCheck(env)) {
            free_list(list);
            return 0;
        }
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_LIST;
        dst->data.list_val = list;
        return 1;
    }

    /* java.util.Map -> MAP */
    if ((*env)->IsInstanceOf(env, value, CLS_MAP)) {
        jobject entrySet = (*env)->CallObjectMethod(env, value, MID_MAP_ENTRY_SET);
        if ((*env)->ExceptionCheck(env) || entrySet == NULL) return 0;
        jobject iter = (*env)->CallObjectMethod(env, entrySet, MID_COLLECTION_ITERATOR);
        if ((*env)->ExceptionCheck(env) || iter == NULL) return 0;

        lattice_map *map = (lattice_map *)calloc(1, sizeof(lattice_map));
        if (map == NULL) {
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return 0;
        }
        size_t cap = 8, count = 0;
        map->entries = (lattice_map_entry *)calloc(cap, sizeof(lattice_map_entry));
        if (map->entries == NULL) {
            free(map);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return 0;
        }
        while ((*env)->CallBooleanMethod(env, iter, MID_ITERATOR_HAS_NEXT)) {
            if ((*env)->ExceptionCheck(env)) {
                map->len = count;
                free_map(map);
                return 0;
            }
            jobject entry = (*env)->CallObjectMethod(env, iter, MID_ITERATOR_NEXT);
            if ((*env)->ExceptionCheck(env) || entry == NULL) {
                if (entry) (*env)->DeleteLocalRef(env, entry);
                map->len = count;
                free_map(map);
                return 0;
            }
            jobject key_obj = (*env)->CallObjectMethod(env, entry, MID_MAP_ENTRY_GET_KEY);
            if ((*env)->ExceptionCheck(env)) {
                (*env)->DeleteLocalRef(env, entry);
                if (key_obj) (*env)->DeleteLocalRef(env, key_obj);
                map->len = count;
                free_map(map);
                return 0;
            }
            jobject val = (*env)->CallObjectMethod(env, entry, MID_MAP_ENTRY_GET_VALUE);
            if ((*env)->ExceptionCheck(env)) {
                (*env)->DeleteLocalRef(env, entry);
                if (key_obj) (*env)->DeleteLocalRef(env, key_obj);
                if (val) (*env)->DeleteLocalRef(env, val);
                map->len = count;
                free_map(map);
                return 0;
            }
            if (key_obj == NULL || !(*env)->IsInstanceOf(env, key_obj, CLS_STRING)) {
                (*env)->DeleteLocalRef(env, entry);
                if (key_obj) (*env)->DeleteLocalRef(env, key_obj);
                if (val) (*env)->DeleteLocalRef(env, val);
                map->len = count;
                free_map(map);
                throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
                return 0;
            }
            jstring key = (jstring)key_obj;
            if (count == cap) {
                size_t old_cap = cap;
                cap *= 2;
                lattice_map_entry *grown = (lattice_map_entry *)
                    realloc(map->entries, cap * sizeof(lattice_map_entry));
                if (grown == NULL) {
                    (*env)->DeleteLocalRef(env, entry);
                    (*env)->DeleteLocalRef(env, key_obj);
                    if (val) (*env)->DeleteLocalRef(env, val);
                    map->len = count;
                    free_map(map);
                    throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
                    return 0;
                }
                memset(grown + old_cap, 0, (cap - old_cap) * sizeof(lattice_map_entry));
                map->entries = grown;
            }
            size_t keyLen = 0;
            char *keyBuf = jstring_to_utf8(env, key, &keyLen);
            if (keyBuf == NULL) {
                (*env)->DeleteLocalRef(env, entry);
                (*env)->DeleteLocalRef(env, key_obj);
                if (val) (*env)->DeleteLocalRef(env, val);
                map->len = count;
                free_map(map);
                return 0;
            }
            map->entries[count].key = keyBuf;
            map->entries[count].key_len = keyLen;
            if (!fill_value(env, &map->entries[count].value, val)) {
                (*env)->DeleteLocalRef(env, entry);
                (*env)->DeleteLocalRef(env, key_obj);
                if (val) (*env)->DeleteLocalRef(env, val);
                free((void *)map->entries[count].key);
                free_value_tree(&map->entries[count].value);
                map->len = count;
                free_map(map);
                return 0;
            }
            count++;
            (*env)->DeleteLocalRef(env, entry);
            (*env)->DeleteLocalRef(env, key_obj);
            if (val) (*env)->DeleteLocalRef(env, val);
        }
        if ((*env)->ExceptionCheck(env)) {
            map->len = count;
            free_map(map);
            return 0;
        }
        map->len = count;
        memset(dst, 0, sizeof(*dst));
        dst->type = LATTICE_VALUE_MAP;
        dst->data.map_val = map;
        return 1;
    }

    throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
    return 0;
}

/* Free a borrowed-call tree built by fill_value. */
static void release_value_tree(lattice_value *v) {
    free_value_tree(v);
}

/* ------------------------------------------------------------------ */
/* Value conversion: lattice_value -> Java Object                      */
/* ------------------------------------------------------------------ */

static jobject value_to_java(JNIEnv *env, const lattice_value *v) {
    switch (v->type) {
        case LATTICE_VALUE_NULL:
            return NULL;
        case LATTICE_VALUE_BOOL:
            return (*env)->NewObject(env, CLS_BOOL, MID_BOOL_INIT,
                (jboolean)(v->data.bool_val ? JNI_TRUE : JNI_FALSE));
        case LATTICE_VALUE_INT:
            return (*env)->NewObject(env, CLS_LONG, MID_LONG_INIT,
                (jlong)v->data.int_val);
        case LATTICE_VALUE_FLOAT:
            return (*env)->NewObject(env, CLS_DOUBLE, MID_DOUBLE_INIT,
                (jdouble)v->data.float_val);
        case LATTICE_VALUE_STRING:
            return utf8_to_jstring(env, v->data.string_val.ptr, v->data.string_val.len);
        case LATTICE_VALUE_BYTES: {
            jsize len = (jsize)v->data.bytes_val.len;
            jbyteArray arr = (*env)->NewByteArray(env, len);
            if (arr == NULL) return NULL;
            if (len > 0 && v->data.bytes_val.ptr != NULL) {
                (*env)->SetByteArrayRegion(env, arr, 0, len,
                                           (const jbyte *)v->data.bytes_val.ptr);
            }
            return arr;
        }
        case LATTICE_VALUE_VECTOR: {
            jsize dims = (jsize)v->data.vector_val.dimensions;
            jfloatArray arr = (*env)->NewFloatArray(env, dims);
            if (arr == NULL) return NULL;
            if (dims > 0 && v->data.vector_val.ptr != NULL) {
                (*env)->SetFloatArrayRegion(env, arr, 0, dims, v->data.vector_val.ptr);
            }
            return arr;
        }
        case LATTICE_VALUE_LIST: {
            lattice_list *list = v->data.list_val;
            jobject out = (*env)->NewObject(env, CLS_ARRAYLIST, MID_ARRAYLIST_INIT,
                                            (jint)(list ? list->len : 0));
            if (out == NULL) return NULL;
            if (list != NULL) {
                for (size_t i = 0; i < list->len; i++) {
                    jobject item = value_to_java(env, &list->items[i]);
                    if ((*env)->ExceptionCheck(env)) {
                        if (item != NULL) (*env)->DeleteLocalRef(env, item);
                        return NULL;
                    }
                    (*env)->CallBooleanMethod(env, out, MID_ARRAYLIST_ADD, item);
                    if (item != NULL) (*env)->DeleteLocalRef(env, item);
                    if ((*env)->ExceptionCheck(env)) return NULL;
                }
            }
            return out;
        }
        case LATTICE_VALUE_MAP: {
            lattice_map *map = v->data.map_val;
            jobject out = (*env)->NewObject(env, CLS_LINKED_HASH_MAP, MID_LHM_INIT);
            if (out == NULL) return NULL;
            if (map != NULL) {
                for (size_t i = 0; i < map->len; i++) {
                    jstring key = utf8_to_jstring(env, map->entries[i].key,
                                                  map->entries[i].key_len);
                    if ((*env)->ExceptionCheck(env)) {
                        if (key) (*env)->DeleteLocalRef(env, key);
                        return NULL;
                    }
                    jobject val = value_to_java(env, &map->entries[i].value);
                    if ((*env)->ExceptionCheck(env)) {
                        if (key) (*env)->DeleteLocalRef(env, key);
                        if (val) (*env)->DeleteLocalRef(env, val);
                        return NULL;
                    }
                    jobject prev = (*env)->CallObjectMethod(env, out, MID_LHM_PUT,
                                                            key ? (jobject)key : NULL,
                                                            val ? val : NULL);
                    if (prev) (*env)->DeleteLocalRef(env, prev);
                    if (key) (*env)->DeleteLocalRef(env, key);
                    if (val) (*env)->DeleteLocalRef(env, val);
                    if ((*env)->ExceptionCheck(env)) return NULL;
                }
            }
            return out;
        }
        case LATTICE_VALUE_SPAN:
            return (*env)->NewObject(env, CLS_SPAN, MID_SPAN_INIT,
                (jlong)v->data.span_val.blob_id,
                (jlong)(uint64_t)v->data.span_val.offset,
                (jlong)(uint64_t)v->data.span_val.length);
        default:
            throw_lattice(env, LATTICE_ERROR_UNSUPPORTED);
            return NULL;
    }
}

/* Convert an owned lattice_value tree to Java and then free it. */
static jobject take_owned_value(JNIEnv *env, lattice_value *v) {
    jobject out = value_to_java(env, v);
    lattice_value_free(v);
    return out;
}

/* ------------------------------------------------------------------ */
/* Database lifecycle                                                  */
/* ------------------------------------------------------------------ */

JNIEXPORT jstring JNICALL
Java_io_latticedb_Native_version(JNIEnv *env, jclass cls) {
    init_cache(env);
    (void)cls;
    return (*env)->NewStringUTF(env, lattice_version());
}

/* Fill a lattice_open_options_v5 from the Java arguments, shared by open and
 * deserialize so the same values mean the same thing to both. The v5 fields
 * are 0 for "not set". A value that does not fit its C field is refused here
 * (INVALID_ARG thrown, false returned) rather than truncated into a valid one;
 * one that fits but is out of range is refused by the C API. */
static bool fill_open_options_v5(JNIEnv *env, lattice_open_options_v5 *opts,
        jboolean create, jboolean read_only, jint cache_size_mb, jint page_size,
        jboolean enable_vector, jint vector_dimensions, jboolean enable_wal,
        jboolean enable_adjacency_cache, jboolean lock, jint sync_mode,
        jint full_fsync, jint vector_metric, jint vector_m,
        jint vector_ef_construction, jint changefeed_retention,
        jlong changefeed_retention_value) {
    /* The v5 fields are 0 for "not set". A value that does not fit its C
     * field is refused here rather than truncated into a valid one; one that
     * fits but is out of range is refused by lattice_open_v5. */
    if (vector_dimensions < 0 || vector_dimensions > 65535 ||
        sync_mode < 0 || sync_mode > 255 || full_fsync < 0 || full_fsync > 255 ||
        vector_metric < 0 || vector_metric > 255 || vector_m < 0 ||
        vector_m > 65535 || vector_ef_construction < 0 ||
        vector_ef_construction > 65535 || changefeed_retention < 0 ||
        changefeed_retention > 255) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return false;
    }
    memset(opts, 0, sizeof(*opts));
    opts->struct_size = sizeof(*opts);
    opts->create = create == JNI_TRUE;
    opts->read_only = read_only == JNI_TRUE;
    opts->cache_size_mb = cache_size_mb <= 0 ? 0 : (uint32_t)cache_size_mb;
    opts->page_size = page_size <= 0 ? 4096 : (uint32_t)page_size;
    opts->enable_vector = enable_vector == JNI_TRUE;
    /* 0 means the file's dimensions, as in the C API; the Java default of
     * 128 is OpenOptions' to apply, not this layer's. */
    opts->vector_dimensions = (uint16_t)vector_dimensions;
    opts->enable_wal = enable_wal == JNI_TRUE;
    opts->enable_adjacency_cache = enable_adjacency_cache == JNI_TRUE;
    opts->lock = lock == JNI_TRUE;
    opts->sync_mode = (uint8_t)sync_mode;
    opts->full_fsync = (uint8_t)full_fsync;
    opts->vector_metric = (uint8_t)vector_metric;
    opts->vector_m = (uint16_t)vector_m;
    opts->vector_ef_construction = (uint16_t)vector_ef_construction;
    opts->changefeed_retention = (uint8_t)changefeed_retention;
    /* An unsigned 64-bit count or duration carried in a jlong. */
    opts->changefeed_retention_value = (uint64_t)changefeed_retention_value;
    return true;
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_open(JNIEnv *env, jclass cls, jstring path,
        jboolean create, jboolean read_only, jint cache_size_mb, jint page_size,
        jboolean enable_vector, jint vector_dimensions, jboolean enable_wal,
        jboolean enable_adjacency_cache, jboolean lock, jint sync_mode,
        jint full_fsync, jint vector_metric, jint vector_m,
        jint vector_ef_construction, jint changefeed_retention,
        jlong changefeed_retention_value) {
    init_cache(env);
    (void)cls;
    lattice_open_options_v5 opts;
    if (!fill_open_options_v5(env, &opts, create, read_only, cache_size_mb,
            page_size, enable_vector, vector_dimensions, enable_wal,
            enable_adjacency_cache, lock, sync_mode, full_fsync, vector_metric,
            vector_m, vector_ef_construction, changefeed_retention,
            changefeed_retention_value)) {
        return 0;
    }

    size_t path_len = 0;
    char *path_buf = jstring_to_utf8(env, path, &path_len);
    if (path_buf == NULL && (*env)->ExceptionCheck(env)) return 0;

    lattice_database *db = NULL;
    lattice_error rc = lattice_open_v5(path_buf, &opts, &db);
    free(path_buf);
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)db;
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_openEncrypted(JNIEnv *env, jclass cls, jstring path,
        jstring encryption_key, jboolean create, jboolean read_only,
        jint cache_size_mb, jint page_size, jboolean enable_vector,
        jint vector_dimensions, jboolean enable_wal,
        jboolean enable_adjacency_cache, jboolean lock, jint sync_mode,
        jint full_fsync, jint vector_metric, jint vector_m,
        jint vector_ef_construction, jint changefeed_retention,
        jlong changefeed_retention_value) {
    init_cache(env);
    (void)cls;
    if (encryption_key == NULL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return 0;
    }
    lattice_open_options_v5 opts;
    if (!fill_open_options_v5(env, &opts, create, read_only, cache_size_mb,
            page_size, enable_vector, vector_dimensions, enable_wal,
            enable_adjacency_cache, lock, sync_mode, full_fsync, vector_metric,
            vector_m, vector_ef_construction, changefeed_retention,
            changefeed_retention_value)) {
        return 0;
    }

    size_t path_len = 0;
    char *path_buf = jstring_to_utf8(env, path, &path_len);
    if (path_buf == NULL && (*env)->ExceptionCheck(env)) return 0;

    size_t key_len = 0;
    char *key_buf = jstring_to_utf8(env, encryption_key, &key_len);
    if (key_buf == NULL && (*env)->ExceptionCheck(env)) {
        free(path_buf);
        return 0;
    }

    lattice_database *db = NULL;
    lattice_error rc = lattice_open_encrypted(
        path_buf, (const uint8_t *)key_buf, key_len, &opts, &db);
    if (key_buf != NULL && key_len > 0) {
        memset(key_buf, 0, key_len);
    }
    free(key_buf);
    free(path_buf);
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)db;
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_serialize(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env);
    (void)cls;
    uint8_t *bytes = NULL;
    size_t len = 0;
    lattice_error rc = lattice_serialize(
        (lattice_database *)(uintptr_t)db_handle, &bytes, &len);
    if (!check(env, rc)) return NULL;
    if (len > INT32_MAX) {
        lattice_free_bytes(bytes, len);
        throw_lattice(env, LATTICE_ERROR_VALUE_TOO_LARGE);
        return NULL;
    }

    jbyteArray out = (*env)->NewByteArray(env, (jsize)len);
    if (out == NULL) {
        lattice_free_bytes(bytes, len);
        return NULL;
    }
    if (len > 0) {
        (*env)->SetByteArrayRegion(env, out, 0, (jsize)len, (const jbyte *)bytes);
    }
    lattice_free_bytes(bytes, len);
    return out;
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_deserialize(JNIEnv *env, jclass cls, jbyteArray bytes,
        jint cache_size_mb, jint page_size, jboolean enable_vector,
        jint vector_dimensions, jboolean enable_wal,
        jboolean enable_adjacency_cache, jboolean lock, jint sync_mode,
        jint full_fsync, jint vector_metric, jint vector_m,
        jint vector_ef_construction, jint changefeed_retention,
        jlong changefeed_retention_value) {
    init_cache(env);
    (void)cls;
    if (bytes == NULL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return 0;
    }

    /* create and read_only are ignored by lattice_deserialize_v5. */
    lattice_open_options_v5 opts;
    if (!fill_open_options_v5(env, &opts, JNI_FALSE, JNI_FALSE, cache_size_mb,
            page_size, enable_vector, vector_dimensions, enable_wal,
            enable_adjacency_cache, lock, sync_mode, full_fsync, vector_metric,
            vector_m, vector_ef_construction, changefeed_retention,
            changefeed_retention_value)) {
        return 0;
    }

    jsize len = (*env)->GetArrayLength(env, bytes);
    jbyte *data = len > 0 ? (*env)->GetByteArrayElements(env, bytes, NULL) : NULL;
    if (len > 0 && data == NULL) return 0;

    lattice_database *db = NULL;
    lattice_error rc = lattice_deserialize_v5(
        (const uint8_t *)data, (size_t)len, &opts, &db);
    if (data != NULL) {
        (*env)->ReleaseByteArrayElements(env, bytes, data, JNI_ABORT);
    }
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)db;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_close(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env);
    (void)cls;
    lattice_database *db = (lattice_database *)(uintptr_t)db_handle;
    if (db == NULL) return;
    check(env, lattice_close(db));
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_begin(JNIEnv *env, jclass cls, jlong db_handle,
                               jboolean read_only) {
    init_cache(env);
    (void)cls;
    lattice_txn *txn = NULL;
    lattice_error rc = lattice_begin((lattice_database *)(uintptr_t)db_handle,
        read_only == JNI_TRUE ? LATTICE_TXN_READ_ONLY : LATTICE_TXN_READ_WRITE,
        &txn);
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)txn;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_commit(JNIEnv *env, jclass cls, jlong txn_handle) {
    init_cache(env);
    (void)cls;
    check(env, lattice_commit((lattice_txn *)(uintptr_t)txn_handle));
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_rollback(JNIEnv *env, jclass cls, jlong txn_handle) {
    init_cache(env);
    (void)cls;
    check(env, lattice_rollback((lattice_txn *)(uintptr_t)txn_handle));
}

/* ------------------------------------------------------------------ */
/* Node operations                                                     */
/* ------------------------------------------------------------------ */

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_nodeCreate(JNIEnv *env, jclass cls, jlong txn_handle,
                                    jstring label) {
    init_cache(env);
    (void)cls;
    size_t len = 0;
    char *buf = label ? jstring_to_utf8(env, label, &len)
                      : (char *)calloc(1, 1);
    if ((*env)->ExceptionCheck(env)) { free(buf); return 0; }
    lattice_node_id id = 0;
    lattice_error rc = lattice_node_create((lattice_txn *)(uintptr_t)txn_handle,
                                           buf ? buf : "", &id);
    free(buf);
    if (!check(env, rc)) return 0;
    return (jlong)id;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeAddLabel(JNIEnv *env, jclass cls, jlong txn_handle,
                                      jlong node_id, jstring label) {
    init_cache(env);
    (void)cls;
    char *buf = jstring_to_utf8(env, label, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) return;
    lattice_error rc = lattice_node_add_label((lattice_txn *)(uintptr_t)txn_handle,
                                              (lattice_node_id)node_id, buf);
    free(buf);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeRemoveLabel(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jlong node_id, jstring label) {
    init_cache(env);
    (void)cls;
    char *buf = jstring_to_utf8(env, label, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) return;
    lattice_error rc = lattice_node_remove_label((lattice_txn *)(uintptr_t)txn_handle,
                                                 (lattice_node_id)node_id, buf);
    free(buf);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeDelete(JNIEnv *env, jclass cls, jlong txn_handle,
                                    jlong node_id) {
    init_cache(env);
    (void)cls;
    check(env, lattice_node_delete((lattice_txn *)(uintptr_t)txn_handle,
                                   (lattice_node_id)node_id));
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeDetachDelete(JNIEnv *env, jclass cls, jlong txn_handle,
                                          jlong node_id) {
    init_cache(env);
    (void)cls;
    check(env, lattice_node_detach_delete((lattice_txn *)(uintptr_t)txn_handle,
                                          (lattice_node_id)node_id));
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeSetProperty(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jlong node_id, jstring key, jobject value) {
    init_cache(env);
    (void)cls;
    lattice_value v = {0};
    if (!fill_value(env, &v, value)) return;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) { release_value_tree(&v); return; }
    lattice_error rc = lattice_node_set_property((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, key_buf, &v);
    free(key_buf);
    release_value_tree(&v);
    check(env, rc);
}

JNIEXPORT jobject JNICALL
Java_io_latticedb_Native_nodeGetProperty(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jlong node_id, jstring key) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return NULL;
    lattice_value v;
    memset(&v, 0, sizeof(v));
    lattice_error rc = lattice_node_get_property((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, key_buf, &v);
    free(key_buf);
    if (rc == LATTICE_ERROR_NOT_FOUND) return NULL; /* missing key -> null */
    if (!check(env, rc)) return NULL;
    return take_owned_value(env, &v);
}

JNIEXPORT jobject JNICALL
Java_io_latticedb_Native_nodeGetProperties(JNIEnv *env, jclass cls, jlong txn_handle,
                                           jlong node_id) {
    init_cache(env);
    (void)cls;
    lattice_value v;
    memset(&v, 0, sizeof(v));
    lattice_error rc = lattice_node_get_properties((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, &v);
    if (!check(env, rc)) return NULL;
    return take_owned_value(env, &v);
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_nodeExists(JNIEnv *env, jclass cls, jlong txn_handle,
                                    jlong node_id) {
    init_cache(env);
    (void)cls;
    bool exists = false;
    lattice_error rc = lattice_node_exists((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, &exists);
    if (!check(env, rc)) return JNI_FALSE;
    return exists ? JNI_TRUE : JNI_FALSE;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_nodeGetLabels(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jlong node_id) {
    init_cache(env);
    (void)cls;
    char *joined = NULL;
    lattice_error rc = lattice_node_get_labels((lattice_txn *)(uintptr_t)txn_handle,
                                               (lattice_node_id)node_id, &joined);
    if (!check(env, rc)) return NULL;
    /* Labels come back comma-separated. Split on commas; labels themselves
     * cannot contain commas in this engine (mirrors Go bridge behavior). */
    jclass strCls = CLS_STRING;
    jobjectArray arr;
    size_t count = 0;
    if (joined != NULL && joined[0] != '\0') {
        count = 1;
        for (const char *p = joined; *p; p++) if (*p == ',') count++;
    }
    arr = (*env)->NewObjectArray(env, (jsize)count, strCls, NULL);
    size_t idx = 0;
    char *cursor = joined;
    while (cursor != NULL && idx < count) {
        char *comma = strchr(cursor, ',');
        size_t seg = comma ? (size_t)(comma - cursor) : strlen(cursor);
        jstring s = utf8_to_jstring(env, cursor, seg);
        (*env)->SetObjectArrayElement(env, arr, (jsize)idx++, s);
        if (s) (*env)->DeleteLocalRef(env, s);
        cursor = comma ? comma + 1 : NULL;
    }
    lattice_free_string(joined);
    return arr;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_getNodesByLabelTxn(JNIEnv *env, jclass cls, jlong txn_handle,
                                            jstring label) {
    init_cache(env);
    (void)cls;
    size_t len = 0;
    char *buf = jstring_to_utf8(env, label, &len);
    if ((*env)->ExceptionCheck(env)) return NULL;
    lattice_node_id *ids = NULL;
    size_t count = 0;
    lattice_error rc = lattice_get_nodes_by_label_txn(
        (lattice_txn *)(uintptr_t)txn_handle, buf, buf ? len : 0, &ids, &count);
    free(buf);
    if (!check(env, rc)) return NULL;
    jlongArray arr = (*env)->NewLongArray(env, (jsize)count);
    if (arr != NULL && count > 0) {
        (*env)->SetLongArrayRegion(env, arr, 0, (jsize)count, (const jlong *)ids);
    }
    lattice_free_node_ids(ids, count);
    return arr;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_getAllNodesTxn(JNIEnv *env, jclass cls, jlong txn_handle) {
    init_cache(env);
    (void)cls;
    lattice_node_id *ids = NULL;
    size_t count = 0;
    lattice_error rc = lattice_get_all_nodes_txn(
        (lattice_txn *)(uintptr_t)txn_handle, &ids, &count);
    if (!check(env, rc)) return NULL;
    jlongArray arr = (*env)->NewLongArray(env, (jsize)count);
    if (arr != NULL && count > 0) {
        (*env)->SetLongArrayRegion(env, arr, 0, (jsize)count, (const jlong *)ids);
    }
    lattice_free_node_ids(ids, count);
    return arr;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_getNodesByLabel(JNIEnv *env, jclass cls, jlong db_handle,
                                         jstring label) {
    init_cache(env);
    (void)cls;
    size_t len = 0;
    char *buf = jstring_to_utf8(env, label, &len);
    if ((*env)->ExceptionCheck(env)) return NULL;
    lattice_node_id *ids = NULL;
    size_t count = 0;
    lattice_error rc = lattice_get_nodes_by_label(
        (lattice_database *)(uintptr_t)db_handle, buf, buf ? len : 0, &ids, &count);
    free(buf);
    if (!check(env, rc)) return NULL;
    jlongArray arr = (*env)->NewLongArray(env, (jsize)count);
    if (arr != NULL && count > 0) {
        (*env)->SetLongArrayRegion(env, arr, 0, (jsize)count, (const jlong *)ids);
    }
    lattice_free_node_ids(ids, count);
    return arr;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createNodePropertyIndex(JNIEnv *env, jclass cls,
        jlong db_handle, jstring label, jstring property) {
    init_cache(env);
    (void)cls;
    char *lb = jstring_to_utf8(env, label, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(lb); return; }
    char *pb = jstring_to_utf8(env, property, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(lb); free(pb); return; }
    lattice_error rc = lattice_node_property_index_create(
        (lattice_database *)(uintptr_t)db_handle, lb, pb);
    free(lb); free(pb);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_dropNodePropertyIndex(JNIEnv *env, jclass cls,
        jlong db_handle, jstring label, jstring property) {
    init_cache(env);
    (void)cls;
    char *lb = jstring_to_utf8(env, label, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(lb); return; }
    char *pb = jstring_to_utf8(env, property, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(lb); free(pb); return; }
    lattice_error rc = lattice_node_property_index_drop(
        (lattice_database *)(uintptr_t)db_handle, lb, pb);
    free(lb); free(pb);
    check(env, rc);
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_findNodesByLabelProperty(JNIEnv *env, jclass cls,
        jlong txn_handle, jstring label, jstring property, jobject value, jint limit) {
    init_cache(env);
    (void)cls;
    if (limit < 0) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    lattice_value v = {0};
    if (!fill_value(env, &v, value)) return NULL;
    size_t lb_len = 0, pb_len = 0;
    char *lb = jstring_to_utf8(env, label, &lb_len);
    if ((*env)->ExceptionCheck(env)) {
        release_value_tree(&v); free(lb); return NULL;
    }
    char *pb = jstring_to_utf8(env, property, &pb_len);
    if ((*env)->ExceptionCheck(env)) {
        release_value_tree(&v); free(lb); free(pb); return NULL;
    }
    lattice_node_id *ids = NULL;
    size_t count = 0;
    lattice_error rc = lattice_nodes_find_by_label_property(
        (lattice_txn *)(uintptr_t)txn_handle, lb, pb, &v, (size_t)limit, &ids, &count);
    release_value_tree(&v); free(lb); free(pb);
    if (!check(env, rc)) return NULL;
    jlongArray arr = (*env)->NewLongArray(env, (jsize)count);
    if (arr != NULL && count > 0) {
        (*env)->SetLongArrayRegion(env, arr, 0, (jsize)count, (const jlong *)ids);
    }
    lattice_free_node_ids(ids, count);
    return arr;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeSetVector(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jlong node_id, jstring key,
                                       jfloatArray vector) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return;
    jsize dims = vector ? (*env)->GetArrayLength(env, vector) : 0;
    const float *ptr = NULL;
    float *copy = NULL;
    if (dims > 0) {
        copy = (float *)malloc(sizeof(float) * (size_t)dims);
        if (copy == NULL) { free(key_buf); throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY); return; }
        (*env)->GetFloatArrayRegion(env, vector, 0, dims, copy);
        ptr = copy;
    }
    lattice_error rc = lattice_node_set_vector((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, key_buf, ptr, (uint32_t)dims);
    free(copy);
    free(key_buf);
    check(env, rc);
}

JNIEXPORT jfloatArray JNICALL
Java_io_latticedb_Native_nodeGetVector(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jlong node_id, jstring key) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return NULL;
    float *vector = NULL;
    uint32_t dims = 0;
    lattice_error rc = lattice_node_get_vector((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, key_buf, &vector, &dims);
    free(key_buf);
    if (!check(env, rc)) return NULL;
    if (vector == NULL) return NULL;
    jfloatArray arr = (*env)->NewFloatArray(env, (jsize)dims);
    if (arr != NULL && dims > 0) {
        (*env)->SetFloatArrayRegion(env, arr, 0, (jsize)dims, vector);
    }
    lattice_free_vector(vector, dims);
    return arr;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_nodeRemoveVector(JNIEnv *env, jclass cls, jlong txn_handle,
                                          jlong node_id, jstring key) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return;
    lattice_error rc = lattice_node_remove_vector((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, key_buf);
    free(key_buf);
    check(env, rc);
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_nodeHasVector(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jlong node_id, jstring key) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return JNI_FALSE;
    bool has_vec = false;
    lattice_error rc = lattice_node_has_vector((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)node_id, key_buf, &has_vec);
    free(key_buf);
    if (!check(env, rc)) return JNI_FALSE;
    return has_vec ? JNI_TRUE : JNI_FALSE;
}

/* ------------------------------------------------------------------ */
/* Batch insert                                                        */
/* ------------------------------------------------------------------ */

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_batchInsert(JNIEnv *env, jclass cls, jlong txn_handle,
                                     jstring label, jobjectArray vectors) {
    init_cache(env);
    (void)cls;
    size_t lb_len = 0;
    char *lb = jstring_to_utf8(env, label, &lb_len);
    if ((*env)->ExceptionCheck(env)) return NULL;
    if (vectors == NULL) {
        free(lb);
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    jsize count = (*env)->GetArrayLength(env, vectors);
    if (count == 0) {
        /* Nothing to insert; the C call rejects an empty batch. */
        free(lb);
        return (*env)->NewLongArray(env, 0);
    }
    lattice_node_with_vector *nodes = NULL;
    float **copies = NULL;
    if (count > 0) {
        nodes = (lattice_node_with_vector *)calloc((size_t)count, sizeof(*nodes));
        copies = (float **)calloc((size_t)count, sizeof(float *));
        if (nodes == NULL || copies == NULL) {
            free(nodes); free(copies); free(lb);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return NULL;
        }
        for (jsize i = 0; i < count; i++) {
            nodes[i].label = lb;
            jfloatArray vec = (jfloatArray)(*env)->GetObjectArrayElement(env, vectors, i);
            jsize dims = vec ? (*env)->GetArrayLength(env, vec) : 0;
            if (dims > 0 && vec != NULL) {
                copies[i] = (float *)malloc(sizeof(float) * (size_t)dims);
                if (copies[i] == NULL) {
                    for (jsize j = 0; j < i; j++) free(copies[j]);
                    free(copies); free(nodes); free(lb);
                    throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
                    return NULL;
                }
                (*env)->GetFloatArrayRegion(env, vec, 0, dims, copies[i]);
                nodes[i].vector = copies[i];
                nodes[i].dimensions = (uint32_t)dims;
            }
            if (vec) (*env)->DeleteLocalRef(env, vec);
        }
    }
    lattice_node_id *ids = (lattice_node_id *)
        calloc(count > 0 ? (size_t)count : 1, sizeof(lattice_node_id));
    uint32_t created = 0;
    lattice_error rc = lattice_batch_insert((lattice_txn *)(uintptr_t)txn_handle,
        nodes, (uint32_t)(count > 0 ? count : 0), ids, &created);
    for (jsize i = 0; i < count; i++) free(copies ? copies[i] : NULL);
    free(copies); free(nodes); free(lb);
    if (!check(env, rc)) { free(ids); return NULL; }
    jlongArray arr = (*env)->NewLongArray(env, (jsize)created);
    if (arr != NULL && created > 0) {
        (*env)->SetLongArrayRegion(env, arr, 0, (jsize)created, (const jlong *)ids);
    }
    free(ids);
    return arr;
}

/* ------------------------------------------------------------------ */
/* Edge operations                                                     */
/* ------------------------------------------------------------------ */

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_edgeCreate(JNIEnv *env, jclass cls, jlong txn_handle,
                                    jlong source, jlong target, jstring edge_type) {
    init_cache(env);
    (void)cls;
    char *buf = edge_type ? jstring_to_utf8(env, edge_type, &(size_t){0})
                          : (char *)calloc(1, 1);
    if ((*env)->ExceptionCheck(env)) { free(buf); return 0; }
    lattice_edge_id id = 0;
    lattice_error rc = lattice_edge_create((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)source, (lattice_node_id)target, buf, &id);
    free(buf);
    if (!check(env, rc)) return 0;
    return (jlong)id;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_edgeDelete(JNIEnv *env, jclass cls, jlong txn_handle,
                                    jlong source, jlong target, jstring edge_type) {
    init_cache(env);
    (void)cls;
    char *buf = edge_type ? jstring_to_utf8(env, edge_type, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return;
    lattice_error rc = lattice_edge_delete((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)source, (lattice_node_id)target, buf);
    free(buf);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_edgeSetProperty(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jlong edge_id, jstring key, jobject value) {
    init_cache(env);
    (void)cls;
    lattice_value v = {0};
    if (!fill_value(env, &v, value)) return;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) { release_value_tree(&v); return; }
    lattice_error rc = lattice_edge_set_property((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_edge_id)edge_id, key_buf, &v);
    free(key_buf);
    release_value_tree(&v);
    check(env, rc);
}

JNIEXPORT jobject JNICALL
Java_io_latticedb_Native_edgeGetProperty(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jlong edge_id, jstring key) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return NULL;
    lattice_value v;
    memset(&v, 0, sizeof(v));
    lattice_error rc = lattice_edge_get_property((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_edge_id)edge_id, key_buf, &v);
    free(key_buf);
    if (rc == LATTICE_ERROR_NOT_FOUND) return NULL; /* missing key -> null */
    if (!check(env, rc)) return NULL;
    return take_owned_value(env, &v);
}

JNIEXPORT jobject JNICALL
Java_io_latticedb_Native_edgeGetProperties(JNIEnv *env, jclass cls, jlong txn_handle,
                                           jlong edge_id) {
    init_cache(env);
    (void)cls;
    lattice_value v;
    memset(&v, 0, sizeof(v));
    lattice_error rc = lattice_edge_get_properties((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_edge_id)edge_id, &v);
    if (!check(env, rc)) return NULL;
    return take_owned_value(env, &v);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_edgeRemoveProperty(JNIEnv *env, jclass cls, jlong txn_handle,
                                            jlong edge_id, jstring key) {
    init_cache(env);
    (void)cls;
    char *key_buf = key ? jstring_to_utf8(env, key, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return;
    lattice_error rc = lattice_edge_remove_property((lattice_txn *)(uintptr_t)txn_handle,
        (lattice_edge_id)edge_id, key_buf);
    free(key_buf);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createEdgePropertyIndex(JNIEnv *env, jclass cls,
        jlong db_handle, jstring edge_type, jstring property) {
    init_cache(env);
    (void)cls;
    char *tb = jstring_to_utf8(env, edge_type, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(tb); return; }
    char *pb = jstring_to_utf8(env, property, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(tb); free(pb); return; }
    lattice_error rc = lattice_edge_property_index_create(
        (lattice_database *)(uintptr_t)db_handle, tb, pb);
    free(tb); free(pb);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_dropEdgePropertyIndex(JNIEnv *env, jclass cls,
        jlong db_handle, jstring edge_type, jstring property) {
    init_cache(env);
    (void)cls;
    char *tb = jstring_to_utf8(env, edge_type, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(tb); return; }
    char *pb = jstring_to_utf8(env, property, &(size_t){0});
    if ((*env)->ExceptionCheck(env)) { free(tb); free(pb); return; }
    lattice_error rc = lattice_edge_property_index_drop(
        (lattice_database *)(uintptr_t)db_handle, tb, pb);
    free(tb); free(pb);
    check(env, rc);
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_findEdgesByTypeProperty(JNIEnv *env, jclass cls,
        jlong txn_handle, jstring edge_type, jstring property, jobject value, jint limit) {
    init_cache(env);
    (void)cls;
    if (limit < 0) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    lattice_value v = {0};
    if (!fill_value(env, &v, value)) return NULL;
    size_t tb_len = 0, pb_len = 0;
    char *tb = jstring_to_utf8(env, edge_type, &tb_len);
    if ((*env)->ExceptionCheck(env)) {
        release_value_tree(&v); free(tb); return NULL;
    }
    char *pb = jstring_to_utf8(env, property, &pb_len);
    if ((*env)->ExceptionCheck(env)) {
        release_value_tree(&v); free(tb); free(pb); return NULL;
    }
    lattice_edge_id *ids = NULL;
    size_t count = 0;
    lattice_error rc = lattice_edges_find_by_type_property(
        (lattice_txn *)(uintptr_t)txn_handle, tb, pb, &v, (size_t)limit, &ids, &count);
    release_value_tree(&v); free(tb); free(pb);
    if (!check(env, rc)) return NULL;
    jlongArray arr = (*env)->NewLongArray(env, (jsize)count);
    if (arr != NULL && count > 0) {
        (*env)->SetLongArrayRegion(env, arr, 0, (jsize)count, (const jlong *)ids);
    }
    lattice_free_edge_ids(ids, count);
    return arr;
}

/* Fetch an edge result set. which: 0=outgoing,1=incoming,2=outgoing-by-type,
 * 3=incoming-by-type,4=scan.
 * Returns Object[2] = { long[] {id, source, target} * n, String[] types }. */
static jobjectArray fetch_edges(JNIEnv *env, jlong txn_handle, jint which,
                                jlong node_id, jstring edge_type, jint limit) {
    char *type_buf = NULL;
    if (which == 2 || which == 3 || which == 4) {
        type_buf = edge_type ? jstring_to_utf8(env, edge_type, &(size_t){0}) : NULL;
        if ((*env)->ExceptionCheck(env)) return NULL;
    } else if (edge_type != NULL) {
        type_buf = jstring_to_utf8(env, edge_type, &(size_t){0});
        if ((*env)->ExceptionCheck(env)) return NULL;
    }
    lattice_txn *txn = (lattice_txn *)(uintptr_t)txn_handle;
    lattice_edge_result *res = NULL;
    lattice_error rc = LATTICE_OK;
    switch (which) {
        case 0: rc = lattice_edge_get_outgoing(txn, (lattice_node_id)node_id, &res); break;
        case 1: rc = lattice_edge_get_incoming(txn, (lattice_node_id)node_id, &res); break;
        case 2: rc = lattice_edge_get_outgoing_by_type(txn, (lattice_node_id)node_id,
                    type_buf ? type_buf : "", (size_t)(limit < 0 ? 0 : limit), &res); break;
        case 3: rc = lattice_edge_get_incoming_by_type(txn, (lattice_node_id)node_id,
                    type_buf ? type_buf : "", (size_t)(limit < 0 ? 0 : limit), &res); break;
        case 4: rc = lattice_edge_scan(txn, type_buf, (size_t)(limit < 0 ? 0 : limit), &res); break;
        default: rc = LATTICE_ERROR_INVALID_ARG; break;
    }
    free(type_buf);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_edge_result_count(res) : 0;
    jlong *triples = (jlong *)malloc(sizeof(jlong) * 3 * (n > 0 ? n : 1));
    jobjectArray types = (*env)->NewObjectArray(env, (jsize)n, CLS_STRING, NULL);
    if (triples == NULL || types == NULL) {
        free(triples);
        lattice_edge_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id src = 0, tgt = 0;
        lattice_edge_id eid = 0;
        const char *type = NULL;
        uint32_t type_len = 0;
        lattice_edge_result_get_id(res, i, &eid);
        lattice_edge_result_get(res, i, &src, &tgt, &type, &type_len);
        triples[3 * i + 0] = (jlong)eid;
        triples[3 * i + 1] = (jlong)src;
        triples[3 * i + 2] = (jlong)tgt;
        jstring jt = utf8_to_jstring(env, type, type_len);
        (*env)->SetObjectArrayElement(env, types, (jsize)i, jt);
        if (jt) (*env)->DeleteLocalRef(env, jt);
    }
    lattice_edge_result_free(res);

    jlongArray idsArr = (*env)->NewLongArray(env, (jsize)(3 * n));
    if (idsArr == NULL) {
        free(triples);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) (*env)->SetLongArrayRegion(env, idsArr, 0, (jsize)(3 * n), triples);
    free(triples);

    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, idsArr);
    (*env)->SetObjectArrayElement(env, out, 1, types);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_edgesOutgoing(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jlong node_id) {
    init_cache(env); (void)cls;
    return fetch_edges(env, txn_handle, 0, node_id, NULL, 0);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_edgesIncoming(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jlong node_id) {
    init_cache(env); (void)cls;
    return fetch_edges(env, txn_handle, 1, node_id, NULL, 0);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_edgesOutgoingByType(JNIEnv *env, jclass cls, jlong txn_handle,
                                             jlong node_id, jstring edge_type, jint limit) {
    init_cache(env); (void)cls;
    return fetch_edges(env, txn_handle, 2, node_id, edge_type, limit);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_edgesIncomingByType(JNIEnv *env, jclass cls, jlong txn_handle,
                                             jlong node_id, jstring edge_type, jint limit) {
    init_cache(env); (void)cls;
    return fetch_edges(env, txn_handle, 3, node_id, edge_type, limit);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_edgesScan(JNIEnv *env, jclass cls, jlong txn_handle,
                                   jstring edge_type, jint limit) {
    init_cache(env); (void)cls;
    return fetch_edges(env, txn_handle, 4, 0, edge_type, limit);
}

/* ------------------------------------------------------------------ */
/* Vector search                                                       */
/* ------------------------------------------------------------------ */

/* Returns Object[2] = { long[] nodeIds, float[] distances }.
 * use_txn selects the txn/db variant. */
static jobject search_vectors(JNIEnv *env, jlong db_handle, jlong txn_handle,
                              jint use_txn, jfloatArray vector, jint k, jint ef_search) {
    if (k < 0 || ef_search < 0 || ef_search > 65535) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    jsize dims = vector ? (*env)->GetArrayLength(env, vector) : 0;
    float *copy = NULL;
    if (dims > 0) {
        copy = (float *)malloc(sizeof(float) * (size_t)dims);
        if (copy == NULL) { throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY); return NULL; }
        (*env)->GetFloatArrayRegion(env, vector, 0, dims, copy);
    }
    lattice_vector_result *res = NULL;
    lattice_error rc;
    if (use_txn) {
        rc = lattice_vector_search_txn((lattice_txn *)(uintptr_t)txn_handle,
            copy, (uint32_t)dims, (uint32_t)k, (uint16_t)ef_search, &res);
    } else {
        rc = lattice_vector_search((lattice_database *)(uintptr_t)db_handle,
            copy, (uint32_t)dims, (uint32_t)k, (uint16_t)ef_search, &res);
    }
    free(copy);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_vector_result_count(res) : 0;
    jlong *ids = (jlong *)malloc(sizeof(jlong) * (n > 0 ? n : 1));
    float *dists = (float *)malloc(sizeof(float) * (n > 0 ? n : 1));
    if (ids == NULL || dists == NULL) {
        free(ids); free(dists); lattice_vector_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id id = 0;
        float d = 0.0f;
        lattice_vector_result_get(res, i, &id, &d);
        ids[i] = (jlong)id;
        dists[i] = d;
    }
    lattice_vector_result_free(res);

    jlongArray idsArr = (*env)->NewLongArray(env, (jsize)n);
    jfloatArray distsArr = (*env)->NewFloatArray(env, (jsize)n);
    if (idsArr == NULL || distsArr == NULL) {
        free(ids); free(dists);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) {
        (*env)->SetLongArrayRegion(env, idsArr, 0, (jsize)n, ids);
        (*env)->SetFloatArrayRegion(env, distsArr, 0, (jsize)n, dists);
    }
    free(ids); free(dists);
    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, idsArr);
    (*env)->SetObjectArrayElement(env, out, 1, distsArr);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_vectorSearch(JNIEnv *env, jclass cls, jlong db_handle,
                                      jfloatArray vector, jint k, jint ef_search) {
    init_cache(env); (void)cls;
    return search_vectors(env, db_handle, 0, 0, vector, k, ef_search);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_vectorSearchTxn(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jfloatArray vector, jint k, jint ef_search) {
    init_cache(env); (void)cls;
    return search_vectors(env, 0, txn_handle, 1, vector, k, ef_search);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createNodeVectorIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                               jstring label, jstring property,
                                               jint dimensions, jint metric,
                                               jint m, jint ef_construction) {
    init_cache(env); (void)cls;
    if (dimensions < 1 || dimensions > 65535 || metric < 0 || metric > 255 ||
        m < 0 || m > 65535 || ef_construction < 0 || ef_construction > 65535) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return;
    }
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return; }
    lattice_error rc = lattice_node_vector_index_create(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "",
        (uint16_t)dimensions, (uint8_t)metric, (uint16_t)m, (uint16_t)ef_construction);
    free(l); free(pr);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_dropNodeVectorIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                             jstring label, jstring property) {
    init_cache(env); (void)cls;
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return; }
    lattice_error rc = lattice_node_vector_index_drop(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "");
    free(l); free(pr);
    check(env, rc);
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_hasNodeVectorIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                            jstring label, jstring property) {
    init_cache(env); (void)cls;
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return JNI_FALSE; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return JNI_FALSE; }
    bool exists = false;
    lattice_error rc = lattice_node_vector_index_exists(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "", &exists);
    free(l); free(pr);
    if (!check(env, rc)) return JNI_FALSE;
    return exists ? JNI_TRUE : JNI_FALSE;
}

static jobject search_scoped_vectors(JNIEnv *env, jlong db_handle, jlong txn_handle,
                                     jint use_txn, jstring label, jstring property,
                                     jfloatArray vector, jint k, jint ef_search) {
    if (k < 0 || ef_search < 0 || ef_search > 65535) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return NULL; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return NULL; }
    jsize dims = vector ? (*env)->GetArrayLength(env, vector) : 0;
    float *copy = NULL;
    if (dims > 0) {
        copy = (float *)malloc(sizeof(float) * (size_t)dims);
        if (copy == NULL) {
            free(l); free(pr);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return NULL;
        }
        (*env)->GetFloatArrayRegion(env, vector, 0, dims, copy);
    }
    lattice_vector_result *res = NULL;
    lattice_error rc;
    if (use_txn) {
        rc = lattice_vector_search_index_txn((lattice_txn *)(uintptr_t)txn_handle,
            l ? l : "", pr ? pr : "", copy, (uint32_t)dims, (uint32_t)k, (uint16_t)ef_search, &res);
    } else {
        rc = lattice_vector_search_index((lattice_database *)(uintptr_t)db_handle,
            l ? l : "", pr ? pr : "", copy, (uint32_t)dims, (uint32_t)k, (uint16_t)ef_search, &res);
    }
    free(l); free(pr); free(copy);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_vector_result_count(res) : 0;
    jlong *ids = (jlong *)malloc(sizeof(jlong) * (n > 0 ? n : 1));
    float *dists = (float *)malloc(sizeof(float) * (n > 0 ? n : 1));
    if (ids == NULL || dists == NULL) {
        free(ids); free(dists); lattice_vector_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id id = 0;
        float d = 0.0f;
        lattice_vector_result_get(res, i, &id, &d);
        ids[i] = (jlong)id;
        dists[i] = d;
    }
    lattice_vector_result_free(res);

    jlongArray idsArr = (*env)->NewLongArray(env, (jsize)n);
    jfloatArray distsArr = (*env)->NewFloatArray(env, (jsize)n);
    if (idsArr == NULL || distsArr == NULL) {
        free(ids); free(dists);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) {
        (*env)->SetLongArrayRegion(env, idsArr, 0, (jsize)n, ids);
        (*env)->SetFloatArrayRegion(env, distsArr, 0, (jsize)n, dists);
    }
    free(ids); free(dists);
    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, idsArr);
    (*env)->SetObjectArrayElement(env, out, 1, distsArr);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_vectorSearchIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                           jstring label, jstring property,
                                           jfloatArray vector, jint k, jint ef_search) {
    init_cache(env); (void)cls;
    return search_scoped_vectors(env, db_handle, 0, 0, label, property, vector, k, ef_search);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_vectorSearchIndexTxn(JNIEnv *env, jclass cls, jlong txn_handle,
                                              jstring label, jstring property,
                                              jfloatArray vector, jint k, jint ef_search) {
    init_cache(env); (void)cls;
    return search_scoped_vectors(env, 0, txn_handle, 1, label, property, vector, k, ef_search);
}

static jobject search_filtered_vectors(JNIEnv *env, jlong db_handle, jlong txn_handle,
                                       jint use_txn, jstring label, jstring vector_property,
                                       jfloatArray vector, jint k, jint ef_search,
                                       jstring filter_property, jobject filter_value) {
    if (k < 0 || ef_search < 0 || ef_search > 65535) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t l_len = 0, vp_len = 0, fp_len = 0;
    char *l = NULL, *vp = NULL, *fp = NULL;
    float *copy = NULL;
    lattice_value fval = {0};

    if (label != NULL) {
        l = jstring_to_utf8(env, label, &l_len);
        if ((*env)->ExceptionCheck(env)) goto fail_sfv;
    }
    if (vector_property != NULL) {
        vp = jstring_to_utf8(env, vector_property, &vp_len);
        if ((*env)->ExceptionCheck(env)) goto fail_sfv;
    }
    if (filter_property != NULL) {
        fp = jstring_to_utf8(env, filter_property, &fp_len);
        if ((*env)->ExceptionCheck(env)) goto fail_sfv;
    }
    if (!fill_value(env, &fval, filter_value)) {
        goto fail_sfv;
    }

    jsize dims = vector ? (*env)->GetArrayLength(env, vector) : 0;
    if (dims > 0) {
        copy = (float *)malloc(sizeof(float) * (size_t)dims);
        if (copy == NULL) {
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            goto fail_sfv;
        }
        (*env)->GetFloatArrayRegion(env, vector, 0, dims, copy);
    }

    const char *label_arg = (l != NULL && l_len > 0) ? l : NULL;
    const char *vprop_arg = (vp != NULL && vp_len > 0) ? vp : NULL;

    lattice_vector_result *res = NULL;
    lattice_error rc;
    if (use_txn) {
        rc = lattice_vector_search_filtered_txn((lattice_txn *)(uintptr_t)txn_handle,
            label_arg, vprop_arg, copy, (uint32_t)dims, (uint32_t)k, (uint16_t)ef_search,
            fp, &fval, &res);
    } else {
        rc = lattice_vector_search_filtered((lattice_database *)(uintptr_t)db_handle,
            label_arg, vprop_arg, copy, (uint32_t)dims, (uint32_t)k, (uint16_t)ef_search,
            fp, &fval, &res);
    }
    release_value_tree(&fval);
    free(l); free(vp); free(fp); free(copy);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_vector_result_count(res) : 0;
    jlong *ids = (jlong *)malloc(sizeof(jlong) * (n > 0 ? n : 1));
    float *dists = (float *)malloc(sizeof(float) * (n > 0 ? n : 1));
    if (ids == NULL || dists == NULL) {
        free(ids); free(dists); lattice_vector_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id id = 0;
        float d = 0.0f;
        lattice_vector_result_get(res, i, &id, &d);
        ids[i] = (jlong)id;
        dists[i] = d;
    }
    lattice_vector_result_free(res);

    jlongArray idsArr = (*env)->NewLongArray(env, (jsize)n);
    jfloatArray distsArr = (*env)->NewFloatArray(env, (jsize)n);
    if (idsArr == NULL || distsArr == NULL) {
        free(ids); free(dists);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) {
        (*env)->SetLongArrayRegion(env, idsArr, 0, (jsize)n, ids);
        (*env)->SetFloatArrayRegion(env, distsArr, 0, (jsize)n, dists);
    }
    free(ids); free(dists);
    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, idsArr);
    (*env)->SetObjectArrayElement(env, out, 1, distsArr);
    return out;

fail_sfv:
    release_value_tree(&fval);
    free(l); free(vp); free(fp); free(copy);
    return NULL;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_vectorSearchFiltered(
        JNIEnv *env, jclass cls, jlong db_handle,
        jstring label, jstring vector_property, jfloatArray vector,
        jint k, jint ef_search, jstring filter_property, jobject filter_value) {
    init_cache(env); (void)cls;
    return search_filtered_vectors(env, db_handle, 0, 0, label, vector_property,
        vector, k, ef_search, filter_property, filter_value);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_vectorSearchFilteredTxn(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jstring label, jstring vector_property, jfloatArray vector,
        jint k, jint ef_search, jstring filter_property, jobject filter_value) {
    init_cache(env); (void)cls;
    return search_filtered_vectors(env, 0, txn_handle, 1, label, vector_property,
        vector, k, ef_search, filter_property, filter_value);
}

/* ------------------------------------------------------------------ */
/* Full-text search                                                    */
/* ------------------------------------------------------------------ */

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createNodeFtsIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                            jstring label, jstring property) {
    init_cache(env);
    (void)cls;
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return; }
    lattice_error rc = lattice_node_fts_index_create(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "");
    free(l); free(pr);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createNodeFtsIndexWithOptions(
    JNIEnv *env, jclass cls, jlong db_handle, jstring label, jstring property,
    jboolean stemming, jboolean split_identifiers, jboolean trigrams,
    jboolean stop_words, jboolean remove_accents) {
    init_cache(env);
    (void)cls;
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return; }
    lattice_fts_index_options opts;
    opts.use_stemming = stemming != JNI_FALSE;
    opts.split_identifiers = split_identifiers != JNI_FALSE;
    opts.trigrams = trigrams != JNI_FALSE;
    opts.remove_stop_words = stop_words != JNI_FALSE;
    opts.remove_accents = remove_accents != JNI_FALSE;
    lattice_error rc = lattice_node_fts_index_create_with_options(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "", &opts);
    free(l); free(pr);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_dropNodeFtsIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                          jstring label, jstring property) {
    init_cache(env);
    (void)cls;
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return; }
    lattice_error rc = lattice_node_fts_index_drop(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "");
    free(l); free(pr);
    check(env, rc);
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_hasNodeFtsIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                         jstring label, jstring property) {
    init_cache(env);
    (void)cls;
    size_t l_len = 0, p_len = 0;
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(l); return JNI_FALSE; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(l); free(pr); return JNI_FALSE; }
    bool exists = false;
    lattice_error rc = lattice_node_fts_index_exists(
        (lattice_database *)(uintptr_t)db_handle, l ? l : "", pr ? pr : "", &exists);
    free(l); free(pr);
    if (!check(env, rc)) return JNI_FALSE;
    return exists ? JNI_TRUE : JNI_FALSE;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createEdgeFtsIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                            jstring edge_type, jstring property) {
    init_cache(env);
    (void)cls;
    size_t t_len = 0, p_len = 0;
    char *t = jstring_to_utf8(env, edge_type, &t_len);
    if ((*env)->ExceptionCheck(env)) { free(t); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(t); free(pr); return; }
    lattice_error rc = lattice_edge_fts_index_create(
        (lattice_database *)(uintptr_t)db_handle, t ? t : "", pr ? pr : "");
    free(t); free(pr);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_createEdgeFtsIndexWithOptions(
    JNIEnv *env, jclass cls, jlong db_handle, jstring edge_type, jstring property,
    jboolean stemming, jboolean split_identifiers, jboolean trigrams,
    jboolean stop_words, jboolean remove_accents) {
    init_cache(env);
    (void)cls;
    size_t t_len = 0, p_len = 0;
    char *t = jstring_to_utf8(env, edge_type, &t_len);
    if ((*env)->ExceptionCheck(env)) { free(t); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(t); free(pr); return; }
    lattice_fts_index_options opts;
    opts.use_stemming = stemming != JNI_FALSE;
    opts.split_identifiers = split_identifiers != JNI_FALSE;
    opts.trigrams = trigrams != JNI_FALSE;
    opts.remove_stop_words = stop_words != JNI_FALSE;
    opts.remove_accents = remove_accents != JNI_FALSE;
    lattice_error rc = lattice_edge_fts_index_create_with_options(
        (lattice_database *)(uintptr_t)db_handle, t ? t : "", pr ? pr : "", &opts);
    free(t); free(pr);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_dropEdgeFtsIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                          jstring edge_type, jstring property) {
    init_cache(env);
    (void)cls;
    size_t t_len = 0, p_len = 0;
    char *t = jstring_to_utf8(env, edge_type, &t_len);
    if ((*env)->ExceptionCheck(env)) { free(t); return; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(t); free(pr); return; }
    lattice_error rc = lattice_edge_fts_index_drop(
        (lattice_database *)(uintptr_t)db_handle, t ? t : "", pr ? pr : "");
    free(t); free(pr);
    check(env, rc);
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_hasEdgeFtsIndex(JNIEnv *env, jclass cls, jlong db_handle,
                                         jstring edge_type, jstring property) {
    init_cache(env);
    (void)cls;
    size_t t_len = 0, p_len = 0;
    char *t = jstring_to_utf8(env, edge_type, &t_len);
    if ((*env)->ExceptionCheck(env)) { free(t); return JNI_FALSE; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(t); free(pr); return JNI_FALSE; }
    bool exists = false;
    lattice_error rc = lattice_edge_fts_index_exists(
        (lattice_database *)(uintptr_t)db_handle, t ? t : "", pr ? pr : "", &exists);
    free(t); free(pr);
    if (!check(env, rc)) return JNI_FALSE;
    return exists ? JNI_TRUE : JNI_FALSE;
}

/* Returns Object[2] = { long[] nodeIds, float[] scores }. fuzzy=1 uses the
 * fuzzy variant with max_distance/min_term_length. */
static jobject fts_search(JNIEnv *env, jlong db_handle, jlong txn_handle, jint use_txn,
                          jstring label, jstring property,
                          jstring query, jint limit, jint fuzzy,
                          jint max_distance, jint min_term_length) {
    if (limit < 0 || (fuzzy && (max_distance < 0 || min_term_length < 0))) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t qlen = 0, l_len = 0, p_len = 0;
    char *q = query ? jstring_to_utf8(env, query, &qlen) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(q); return NULL; }
    char *l = jstring_to_utf8(env, label, &l_len);
    if ((*env)->ExceptionCheck(env)) { free(q); free(l); return NULL; }
    char *pr = jstring_to_utf8(env, property, &p_len);
    if ((*env)->ExceptionCheck(env)) { free(q); free(l); free(pr); return NULL; }

    lattice_fts_result *res = NULL;
    lattice_error rc;
    if (fuzzy) {
        if (use_txn) {
            rc = lattice_fts_search_fuzzy_txn((lattice_txn *)(uintptr_t)txn_handle,
                l, pr, q ? q : "", qlen, (uint32_t)limit, (uint32_t)max_distance,
                (uint32_t)min_term_length, &res);
        } else {
            rc = lattice_fts_search_fuzzy((lattice_database *)(uintptr_t)db_handle,
                l, pr, q ? q : "", qlen, (uint32_t)limit, (uint32_t)max_distance,
                (uint32_t)min_term_length, &res);
        }
    } else {
        if (use_txn) {
            rc = lattice_fts_search_txn((lattice_txn *)(uintptr_t)txn_handle,
                l, pr, q ? q : "", qlen, (uint32_t)limit, &res);
        } else {
            rc = lattice_fts_search((lattice_database *)(uintptr_t)db_handle,
                l, pr, q ? q : "", qlen, (uint32_t)limit, &res);
        }
    }
    free(q); free(l); free(pr);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_fts_result_count(res) : 0;
    jlong *ids = (jlong *)malloc(sizeof(jlong) * (n > 0 ? n : 1));
    float *scores = (float *)malloc(sizeof(float) * (n > 0 ? n : 1));
    if (ids == NULL || scores == NULL) {
        free(ids); free(scores); lattice_fts_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id id = 0;
        float score = 0.0f;
        lattice_fts_result_get(res, i, &id, &score);
        ids[i] = (jlong)id;
        scores[i] = score;
    }
    lattice_fts_result_free(res);

    jlongArray idsArr = (*env)->NewLongArray(env, (jsize)n);
    jfloatArray scoresArr = (*env)->NewFloatArray(env, (jsize)n);
    if (idsArr == NULL || scoresArr == NULL) {
        free(ids); free(scores);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) {
        (*env)->SetLongArrayRegion(env, idsArr, 0, (jsize)n, ids);
        (*env)->SetFloatArrayRegion(env, scoresArr, 0, (jsize)n, scores);
    }
    free(ids); free(scores);
    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, idsArr);
    (*env)->SetObjectArrayElement(env, out, 1, scoresArr);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_ftsSearch(JNIEnv *env, jclass cls, jlong db_handle,
                                   jstring label, jstring property,
                                   jstring query, jint limit) {
    init_cache(env); (void)cls;
    return fts_search(env, db_handle, 0, 0, label, property, query, limit, 0, 0, 0);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_ftsSearchFuzzy(JNIEnv *env, jclass cls, jlong db_handle,
                                        jstring label, jstring property,
                                        jstring query, jint limit, jint max_distance,
                                        jint min_term_length) {
    init_cache(env); (void)cls;
    return fts_search(env, db_handle, 0, 0, label, property, query, limit, 1,
                      max_distance, min_term_length);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_ftsSearchTxn(JNIEnv *env, jclass cls, jlong txn_handle,
                                      jstring label, jstring property,
                                      jstring query, jint limit) {
    init_cache(env); (void)cls;
    return fts_search(env, 0, txn_handle, 1, label, property, query, limit, 0, 0, 0);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_ftsSearchFuzzyTxn(JNIEnv *env, jclass cls, jlong txn_handle,
                                           jstring label, jstring property,
                                           jstring query, jint limit, jint max_distance,
                                           jint min_term_length) {
    init_cache(env); (void)cls;
    return fts_search(env, 0, txn_handle, 1, label, property, query, limit, 1,
                      max_distance, min_term_length);
}

static jobject fts_search_filtered(JNIEnv *env, jlong db_handle, jlong txn_handle, jint use_txn,
                                   jstring label, jstring property,
                                   jstring query, jint limit,
                                   jstring filter_property, jobject filter_value) {
    if (limit < 0) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t dummy = 0;
    char *l = NULL, *pr = NULL, *q = NULL, *fp = NULL;
    lattice_value fval = {0};

    l = label ? jstring_to_utf8(env, label, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_fsf;
    pr = property ? jstring_to_utf8(env, property, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_fsf;
    q = query ? jstring_to_utf8(env, query, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_fsf;
    fp = filter_property ? jstring_to_utf8(env, filter_property, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_fsf;
    if (!fill_value(env, &fval, filter_value)) {
        goto fail_fsf;
    }

    lattice_fts_result *res = NULL;
    lattice_error rc;
    if (use_txn) {
        rc = lattice_fts_search_filtered_txn((lattice_txn *)(uintptr_t)txn_handle,
            l, pr, q, (uint32_t)limit, fp, &fval, &res);
    } else {
        rc = lattice_fts_search_filtered((lattice_database *)(uintptr_t)db_handle,
            l, pr, q, (uint32_t)limit, fp, &fval, &res);
    }
    release_value_tree(&fval);
    free(l); free(pr); free(q); free(fp);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_fts_result_count(res) : 0;
    jlong *ids = (jlong *)malloc(sizeof(jlong) * (n > 0 ? n : 1));
    float *scores = (float *)malloc(sizeof(float) * (n > 0 ? n : 1));
    if (ids == NULL || scores == NULL) {
        free(ids); free(scores); lattice_fts_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id id = 0;
        float score = 0.0f;
        lattice_fts_result_get(res, i, &id, &score);
        ids[i] = (jlong)id;
        scores[i] = score;
    }
    lattice_fts_result_free(res);

    jlongArray idsArr = (*env)->NewLongArray(env, (jsize)n);
    jfloatArray scoresArr = (*env)->NewFloatArray(env, (jsize)n);
    if (idsArr == NULL || scoresArr == NULL) {
        free(ids); free(scores);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) {
        (*env)->SetLongArrayRegion(env, idsArr, 0, (jsize)n, ids);
        (*env)->SetFloatArrayRegion(env, scoresArr, 0, (jsize)n, scores);
    }
    free(ids); free(scores);
    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, idsArr);
    (*env)->SetObjectArrayElement(env, out, 1, scoresArr);
    return out;

fail_fsf:
    release_value_tree(&fval);
    free(l); free(pr); free(q); free(fp);
    return NULL;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_ftsSearchFiltered(
        JNIEnv *env, jclass cls, jlong db_handle,
        jstring label, jstring property, jstring query, jint limit,
        jstring filter_property, jobject filter_value) {
    init_cache(env); (void)cls;
    return fts_search_filtered(env, db_handle, 0, 0, label, property, query, limit,
                               filter_property, filter_value);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_ftsSearchFilteredTxn(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jstring label, jstring property, jstring query, jint limit,
        jstring filter_property, jobject filter_value) {
    init_cache(env); (void)cls;
    return fts_search_filtered(env, 0, txn_handle, 1, label, property, query, limit,
                               filter_property, filter_value);
}

/* ------------------------------------------------------------------ */
/* Streams                                                             */
/* ------------------------------------------------------------------ */

static int publish_stream_common(JNIEnv *env, jlong txn_handle, jstring stream,
                                 jstring kind, jobject payload, jboolean want_seq,
                                 jlong *seq_out) {
    size_t s_len = 0, k_len = 0;
    char *s = jstring_to_utf8(env, stream, &s_len);
    if ((*env)->ExceptionCheck(env)) { free(s); return 0; }
    char *k = kind ? jstring_to_utf8(env, kind, &k_len)
                   : (char *)calloc(1, 1); /* empty -> default kind "message" */
    if ((*env)->ExceptionCheck(env)) { free(s); free(k); return 0; }
    lattice_value v = {0};
    int filled = fill_value(env, &v, payload);
    if ((*env)->ExceptionCheck(env) || !filled) {
        free(s); free(k); release_value_tree(&v);
        return 0;
    }
    lattice_txn *txn = (lattice_txn *)(uintptr_t)txn_handle;
    lattice_error rc;
    if (want_seq == JNI_TRUE) {
        uint64_t sequence = 0;
        rc = lattice_stream_publish_get_sequence(txn, s, s_len, k, k ? k_len : 0, &v, &sequence);
        if (rc == LATTICE_OK && seq_out != NULL) {
            *seq_out = (jlong)sequence;
        }
    } else {
        rc = lattice_stream_publish(txn, s, s_len, k, k ? k_len : 0, &v);
    }
    free(s); free(k);
    release_value_tree(&v);
    return check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_streamPublish(JNIEnv *env, jclass cls, jlong txn_handle,
                                       jstring stream, jstring kind, jobject payload) {
    init_cache(env); (void)cls;
    publish_stream_common(env, txn_handle, stream, kind, payload, JNI_FALSE, NULL);
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_streamPublishGetSequence(JNIEnv *env, jclass cls,
        jlong txn_handle, jstring stream, jstring kind, jobject payload) {
    init_cache(env); (void)cls;
    jlong seq[1] = {0};
    if (!publish_stream_common(env, txn_handle, stream, kind, payload, JNI_TRUE, seq))
        return 0;
    return seq[0];
}

/* Returns Object[3] = { long[] sequences, String[] kinds, Object[] payloads }. */
JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_streamRead(JNIEnv *env, jclass cls, jlong db_handle,
                                    jstring stream, jlong after_sequence, jint limit,
                                    jint timeout_ms) {
    init_cache(env); (void)cls;
    if (limit < 0 || timeout_ms < 0) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t s_len = 0;
    char *s = jstring_to_utf8(env, stream, &s_len);
    if ((*env)->ExceptionCheck(env)) return NULL;
    lattice_stream_batch *batch = NULL;
    lattice_error rc = lattice_stream_read((lattice_database *)(uintptr_t)db_handle,
        s, s_len, (uint64_t)after_sequence, (size_t)limit,
        (uint32_t)timeout_ms, &batch);
    free(s);
    if (!check(env, rc)) return NULL;

    size_t n = batch ? lattice_stream_batch_count(batch) : 0;
    jlong *seqs = (jlong *)malloc(sizeof(jlong) * (n > 0 ? n : 1));
    jobjectArray kinds = (*env)->NewObjectArray(env, (jsize)n, CLS_STRING, NULL);
    jobjectArray payloads = (*env)->NewObjectArray(env, (jsize)n, CLS_OBJECT, NULL);
    if (seqs == NULL || kinds == NULL || payloads == NULL) {
        free(seqs); lattice_stream_batch_free(batch);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        uint64_t seq = 0;
        const char *kind = NULL;
        size_t kind_len = 0;
        const lattice_value *payload = NULL;
        lattice_stream_batch_get(batch, i, &seq, &kind, &kind_len, &payload);
        seqs[i] = (jlong)seq;
        jstring jk = utf8_to_jstring(env, kind, kind_len);
        if ((*env)->ExceptionCheck(env)) {
            if (jk) (*env)->DeleteLocalRef(env, jk);
            free(seqs); lattice_stream_batch_free(batch);
            return NULL;
        }
        (*env)->SetObjectArrayElement(env, kinds, (jsize)i, jk);
        if (jk) (*env)->DeleteLocalRef(env, jk);
        jobject jp = payload ? value_to_java(env, payload) : NULL;
        if ((*env)->ExceptionCheck(env)) {
            if (jp) (*env)->DeleteLocalRef(env, jp);
            free(seqs); lattice_stream_batch_free(batch);
            return NULL;
        }
        (*env)->SetObjectArrayElement(env, payloads, (jsize)i, jp);
        if (jp) (*env)->DeleteLocalRef(env, jp);
    }
    lattice_stream_batch_free(batch);

    jlongArray seqsArr = (*env)->NewLongArray(env, (jsize)n);
    if (seqsArr == NULL) {
        free(seqs);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }
    if (n > 0) (*env)->SetLongArrayRegion(env, seqsArr, 0, (jsize)n, seqs);
    free(seqs);

    jobjectArray out = (*env)->NewObjectArray(env, 3, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, seqsArr);
    (*env)->SetObjectArrayElement(env, out, 1, kinds);
    (*env)->SetObjectArrayElement(env, out, 2, payloads);
    return out;
}

/* Returns Object[2] = { Long offset or null when !exists, Boolean exists }. */
JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_streamGetOffset(JNIEnv *env, jclass cls, jlong db_handle,
                                         jstring stream, jstring consumer) {
    init_cache(env); (void)cls;
    size_t s_len = 0, c_len = 0;
    char *s = jstring_to_utf8(env, stream, &s_len);
    if ((*env)->ExceptionCheck(env)) { free(s); return NULL; }
    char *c = consumer ? jstring_to_utf8(env, consumer, &c_len) : (char *)calloc(1, 1);
    if ((*env)->ExceptionCheck(env)) { free(s); free(c); return NULL; }
    bool offset_exists = false;
    uint64_t sequence = 0;
    lattice_error rc = lattice_stream_get_offset((lattice_database *)(uintptr_t)db_handle,
        s, s_len, c, c ? c_len : 0, &offset_exists, &sequence);
    free(s); free(c);
    if (!check(env, rc)) return NULL;

    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    jobject off = (*env)->NewObject(env, CLS_LONG, MID_LONG_INIT, (jlong)sequence);
    jobject bex = (*env)->NewObject(env, CLS_BOOL, MID_BOOL_INIT,
                                    offset_exists ? JNI_TRUE : JNI_FALSE);
    (*env)->SetObjectArrayElement(env, out, 0, off);
    (*env)->SetObjectArrayElement(env, out, 1, bex);
    return out;
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_streamGetLastSequence(JNIEnv *env, jclass cls,
        jlong db_handle, jstring stream) {
    init_cache(env); (void)cls;
    size_t s_len = 0;
    char *s = jstring_to_utf8(env, stream, &s_len);
    if ((*env)->ExceptionCheck(env)) return 0;
    uint64_t seq = 0;
    lattice_error rc = lattice_stream_get_last_sequence(
        (lattice_database *)(uintptr_t)db_handle, s, s_len, &seq);
    free(s);
    if (!check(env, rc)) return 0;
    return (jlong)seq;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_changefeedStatus(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    uint8_t mode = 0;
    uint64_t value = 0, oldest = 0, last = 0;
    lattice_error rc = lattice_changefeed_status(
        (lattice_database *)(uintptr_t)db_handle, &mode, &value, &oldest, &last);
    if (!check(env, rc)) return NULL;
    jlong out[4] = {(jlong)mode, (jlong)value, (jlong)oldest, (jlong)last};
    jlongArray arr = (*env)->NewLongArray(env, 4);
    if (arr == NULL) return NULL;
    (*env)->SetLongArrayRegion(env, arr, 0, 4, out);
    return arr;
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_changefeedTrim(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    uint64_t removed = 0;
    lattice_error rc = lattice_changefeed_trim(
        (lattice_database *)(uintptr_t)db_handle, &removed);
    if (!check(env, rc)) return 0;
    return (jlong)removed;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_streamSetOffset(JNIEnv *env, jclass cls, jlong txn_handle,
                                         jstring stream, jstring consumer, jlong sequence) {
    init_cache(env); (void)cls;
    size_t s_len = 0, c_len = 0;
    char *s = jstring_to_utf8(env, stream, &s_len);
    if ((*env)->ExceptionCheck(env)) { free(s); return; }
    char *c = consumer ? jstring_to_utf8(env, consumer, &c_len) : (char *)calloc(1, 1);
    if ((*env)->ExceptionCheck(env)) { free(s); free(c); return; }
    lattice_error rc = lattice_stream_set_offset((lattice_txn *)(uintptr_t)txn_handle,
        s, s_len, c, c ? c_len : 0, (uint64_t)sequence);
    free(s); free(c);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_streamTrim(JNIEnv *env, jclass cls, jlong txn_handle,
                                    jstring stream, jlong through_sequence) {
    init_cache(env); (void)cls;
    size_t s_len = 0;
    char *s = jstring_to_utf8(env, stream, &s_len);
    if ((*env)->ExceptionCheck(env)) return;
    lattice_error rc = lattice_stream_trim((lattice_txn *)(uintptr_t)txn_handle,
        s, s_len, (uint64_t)through_sequence);
    free(s);
    check(env, rc);
}

/* ------------------------------------------------------------------ */
/* Query engine                                                        */
/* ------------------------------------------------------------------ */

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_queryPrepare(JNIEnv *env, jclass cls, jlong db_handle,
                                      jstring cypher) {
    init_cache(env); (void)cls;
    size_t len = 0;
    char *buf = jstring_to_utf8(env, cypher, &len);
    if ((*env)->ExceptionCheck(env)) return 0;
    lattice_query *q = NULL;
    lattice_error rc = lattice_query_prepare((lattice_database *)(uintptr_t)db_handle,
        buf ? buf : "", &q);
    free(buf);
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)q;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_queryBind(JNIEnv *env, jclass cls, jlong query_handle,
                                   jstring name, jobject value) {
    init_cache(env); (void)cls;
    lattice_value v = {0};
    if (!fill_value(env, &v, value)) return;
    char *nb = name ? jstring_to_utf8(env, name, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) { release_value_tree(&v); return; }
    lattice_error rc = lattice_query_bind((lattice_query *)(uintptr_t)query_handle,
        nb ? nb : "", &v);
    free(nb);
    release_value_tree(&v);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_queryBindVector(JNIEnv *env, jclass cls, jlong query_handle,
                                         jstring name, jfloatArray vector) {
    init_cache(env); (void)cls;
    char *nb = name ? jstring_to_utf8(env, name, &(size_t){0}) : NULL;
    if ((*env)->ExceptionCheck(env)) return;
    jsize dims = vector ? (*env)->GetArrayLength(env, vector) : 0;
    float *copy = NULL;
    if (dims > 0) {
        copy = (float *)malloc(sizeof(float) * (size_t)dims);
        if (copy == NULL) { free(nb); throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY); return; }
        (*env)->GetFloatArrayRegion(env, vector, 0, dims, copy);
    }
    lattice_error rc = lattice_query_bind_vector((lattice_query *)(uintptr_t)query_handle,
        nb ? nb : "", copy, (uint32_t)dims);
    free(copy);
    free(nb);
    check(env, rc);
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_queryExecute(JNIEnv *env, jclass cls, jlong query_handle,
                                      jlong txn_handle) {
    init_cache(env); (void)cls;
    lattice_result *result = NULL;
    lattice_error rc = lattice_query_execute((lattice_query *)(uintptr_t)query_handle,
        (lattice_txn *)(uintptr_t)txn_handle, &result);
    if (rc != LATTICE_OK) {
        throw_query_error(env, (lattice_query *)(uintptr_t)query_handle, rc);
        return 0;
    }
    return (jlong)(uintptr_t)result;
}

static jbyteArray packed_result_to_byte_array(JNIEnv *env, lattice_packed_result *packed) {
    const uint8_t *data = NULL;
    size_t len = 0;
    lattice_error rc = lattice_packed_result_data(packed, &data, &len);
    if (!check(env, rc)) return NULL;
    if (len > INT32_MAX) {
        throw_lattice(env, LATTICE_ERROR_VALUE_TOO_LARGE);
        return NULL;
    }
    jbyteArray out = (*env)->NewByteArray(env, (jsize)len);
    if (out == NULL) return NULL;
    if (len > 0 && data != NULL) {
        (*env)->SetByteArrayRegion(env, out, 0, (jsize)len, (const jbyte *)data);
    }
    return out;
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_queryExecutePacked(JNIEnv *env, jclass cls, jlong query_handle,
                                            jlong txn_handle) {
    init_cache(env); (void)cls;
    lattice_packed_result *packed = NULL;
    lattice_error rc = lattice_query_execute_packed(
        (lattice_query *)(uintptr_t)query_handle,
        (lattice_txn *)(uintptr_t)txn_handle, &packed);
    if (rc != LATTICE_OK) {
        if (packed != NULL) lattice_packed_result_free(packed);
        throw_query_error(env, (lattice_query *)(uintptr_t)query_handle, rc);
        return NULL;
    }
    jbyteArray out = packed_result_to_byte_array(env, packed);
    lattice_packed_result_free(packed);
    return out;
}

static void free_query_params(lattice_query_param *params, size_t count) {
    if (params == NULL) return;
    for (size_t i = 0; i < count; i++) {
        free((void *)params[i].name);
        release_value_tree(&params[i].value);
    }
    free(params);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_databaseQueryPacked(JNIEnv *env, jclass cls, jlong db_handle,
                                             jstring cypher, jobjectArray param_names,
                                             jobjectArray param_values) {
    init_cache(env); (void)cls;
    size_t cypher_len = 0;
    char *cypher_buf = jstring_to_utf8(env, cypher, &cypher_len);
    if ((*env)->ExceptionCheck(env)) {
        free(cypher_buf);
        return NULL;
    }

    jsize names_len = param_names ? (*env)->GetArrayLength(env, param_names) : 0;
    jsize values_len = param_values ? (*env)->GetArrayLength(env, param_values) : 0;
    if (names_len != values_len || names_len < 0) {
        free(cypher_buf);
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }

    size_t param_count = (size_t)names_len;
    lattice_query_param *params = NULL;
    if (param_count > 0) {
        params = (lattice_query_param *)calloc(param_count, sizeof(lattice_query_param));
        if (params == NULL) {
            free(cypher_buf);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return NULL;
        }
        for (size_t i = 0; i < param_count; i++) {
            jstring jname = (jstring)(*env)->GetObjectArrayElement(env, param_names, (jsize)i);
            if ((*env)->ExceptionCheck(env)) {
                if (jname) (*env)->DeleteLocalRef(env, jname);
                free_query_params(params, i);
                free(cypher_buf);
                return NULL;
            }
            if (jname == NULL) {
                free_query_params(params, i);
                free(cypher_buf);
                throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
                return NULL;
            }
            size_t name_len = 0;
            char *name_buf = jstring_to_utf8(env, jname, &name_len);
            (*env)->DeleteLocalRef(env, jname);
            if ((*env)->ExceptionCheck(env) || name_buf == NULL) {
                free(name_buf);
                free_query_params(params, i);
                free(cypher_buf);
                return NULL;
            }
            params[i].name = name_buf;

            jobject jval = (*env)->GetObjectArrayElement(env, param_values, (jsize)i);
            if ((*env)->ExceptionCheck(env)) {
                if (jval) (*env)->DeleteLocalRef(env, jval);
                free((void *)params[i].name);
                free_query_params(params, i);
                free(cypher_buf);
                return NULL;
            }
            int ok = fill_value(env, &params[i].value, jval);
            if (jval) (*env)->DeleteLocalRef(env, jval);
            if (!ok) {
                free((void *)params[i].name);
                release_value_tree(&params[i].value);
                free_query_params(params, i);
                free(cypher_buf);
                return NULL;
            }
        }
    }

    lattice_packed_result *packed = NULL;
    lattice_error rc = lattice_database_query_packed(
        (lattice_database *)(uintptr_t)db_handle,
        cypher_buf ? cypher_buf : "",
        cypher_len,
        params,
        param_count,
        &packed);
    free_query_params(params, param_count);
    free(cypher_buf);

    if (rc != LATTICE_OK) {
        throw_packed_query_error(env, packed, rc);
        if (packed != NULL) lattice_packed_result_free(packed);
        return NULL;
    }
    jbyteArray out = packed_result_to_byte_array(env, packed);
    lattice_packed_result_free(packed);
    return out;
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_queryWrites(JNIEnv *env, jclass cls, jlong db_handle,
                                     jstring cypher) {
    init_cache(env); (void)cls;
    /* Prepare a scratch query to ask whether it writes. */
    size_t len = 0;
    char *buf = jstring_to_utf8(env, cypher, &len);
    if ((*env)->ExceptionCheck(env)) return JNI_FALSE;
    lattice_query *q = NULL;
    lattice_error rc = lattice_query_prepare((lattice_database *)(uintptr_t)db_handle,
        buf ? buf : "", &q);
    free(buf);
    if (rc != LATTICE_OK || q == NULL) return JNI_FALSE; /* parse fails: weaker tx is fine */
    jboolean writes = lattice_query_writes(q) ? JNI_TRUE : JNI_FALSE;
    lattice_query_free(q);
    return writes;
}

JNIEXPORT jboolean JNICALL
Java_io_latticedb_Native_resultNext(JNIEnv *env, jclass cls, jlong result_handle) {
    init_cache(env); (void)cls;
    return lattice_result_next((lattice_result *)(uintptr_t)result_handle)
               ? JNI_TRUE : JNI_FALSE;
}

JNIEXPORT jint JNICALL
Java_io_latticedb_Native_resultColumnCount(JNIEnv *env, jclass cls, jlong result_handle) {
    init_cache(env); (void)cls;
    return (jint)lattice_result_column_count((lattice_result *)(uintptr_t)result_handle);
}

JNIEXPORT jstring JNICALL
Java_io_latticedb_Native_resultColumnName(JNIEnv *env, jclass cls, jlong result_handle,
                                          jint index) {
    init_cache(env); (void)cls;
    const char *name = lattice_result_column_name(
        (lattice_result *)(uintptr_t)result_handle, (uint32_t)index);
    return name ? utf8_to_jstring(env, name, strlen(name)) : NULL;
}

JNIEXPORT jobject JNICALL
Java_io_latticedb_Native_resultGet(JNIEnv *env, jclass cls, jlong result_handle,
                                   jint index) {
    init_cache(env); (void)cls;
    lattice_value v;
    memset(&v, 0, sizeof(v));
    lattice_error rc = lattice_result_get((lattice_result *)(uintptr_t)result_handle,
        (uint32_t)index, &v);
    if (!check(env, rc)) return NULL;
    /* Borrowed from the result handle: convert only. */
    jobject out = value_to_java(env, &v);
    return out;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_resultFree(JNIEnv *env, jclass cls, jlong result_handle) {
    init_cache(env); (void)cls;
    if (result_handle == 0) return;
    lattice_result_free((lattice_result *)(uintptr_t)result_handle);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_queryFree(JNIEnv *env, jclass cls, jlong query_handle) {
    init_cache(env); (void)cls;
    if (query_handle == 0) return;
    lattice_query_free((lattice_query *)(uintptr_t)query_handle);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_cacheClear(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    check(env, lattice_query_cache_clear((lattice_database *)(uintptr_t)db_handle));
}

/* Returns Object[3] = { Integer entries, Long hits, Long misses }. */
JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_cacheStats(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    uint32_t entries = 0;
    uint64_t hits = 0, misses = 0;
    lattice_error rc = lattice_query_cache_stats(
        (lattice_database *)(uintptr_t)db_handle, &entries, &hits, &misses);
    if (!check(env, rc)) return NULL;
    jobjectArray out = (*env)->NewObjectArray(env, 3, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    jobject e = (*env)->NewObject(env, CLS_INTEGER, MID_INT_INIT, (jint)entries);
    jobject h = (*env)->NewObject(env, CLS_LONG, MID_LONG_INIT, (jlong)hits);
    jobject m = (*env)->NewObject(env, CLS_LONG, MID_LONG_INIT, (jlong)misses);
    (*env)->SetObjectArrayElement(env, out, 0, e);
    (*env)->SetObjectArrayElement(env, out, 1, h);
    (*env)->SetObjectArrayElement(env, out, 2, m);
    return out;
}

/* ------------------------------------------------------------------ */
/* Checkpoints                                                         */
/* ------------------------------------------------------------------ */

/* Returns long[4] = { pages_flushed, duration_ns, checkpoint_lsn,
 * wal_truncated (0 or 1) }. */
JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_checkpoint(JNIEnv *env, jclass cls, jlong db_handle,
                                    jint mode) {
    init_cache(env); (void)cls;
    lattice_checkpoint_stats stats;
    memset(&stats, 0, sizeof(stats));
    lattice_error rc = lattice_checkpoint(
        (lattice_database *)(uintptr_t)db_handle,
        (lattice_checkpoint_mode)mode, &stats);
    if (!check(env, rc)) return NULL;
    jlong values[4];
    values[0] = (jlong)stats.pages_flushed;
    values[1] = (jlong)stats.duration_ns;
    values[2] = (jlong)stats.checkpoint_lsn;
    values[3] = stats.wal_truncated ? 1 : 0;
    jlongArray out = (*env)->NewLongArray(env, 4);
    if (out == NULL) return NULL;
    (*env)->SetLongArrayRegion(env, out, 0, 4, values);
    return out;
}

/* The Java side refuses negative arguments, so both convert as they are. */
JNIEXPORT void JNICALL
Java_io_latticedb_Native_setAutoCheckpoint(JNIEnv *env, jclass cls,
                                           jlong db_handle, jlong max_wal_frames,
                                           jlong min_interval_ms) {
    init_cache(env); (void)cls;
    check(env, lattice_set_auto_checkpoint(
        (lattice_database *)(uintptr_t)db_handle,
        (uint64_t)max_wal_frames, (uint64_t)min_interval_ms));
}

/* Returns long[4] = { bytes_copied, pages_copied, pages_flushed, duration_ns }. */
JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_backup(JNIEnv *env, jclass cls, jlong db_handle,
                                jstring dest_path) {
    init_cache(env); (void)cls;
    if (dest_path == NULL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t len = 0;
    char *dest = jstring_to_utf8(env, dest_path, &len);
    if ((*env)->ExceptionCheck(env)) { free(dest); return NULL; }
    if (dest == NULL || len == 0) {
        free(dest);
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    lattice_backup_stats stats;
    memset(&stats, 0, sizeof(stats));
    lattice_error rc = lattice_database_backup(
        (lattice_database *)(uintptr_t)db_handle, dest, &stats);
    free(dest);
    if (!check(env, rc)) return NULL;
    jlong values[4];
    values[0] = (jlong)stats.bytes_copied;
    values[1] = (jlong)stats.pages_copied;
    values[2] = (jlong)stats.pages_flushed;
    values[3] = (jlong)stats.duration_ns;
    jlongArray out = (*env)->NewLongArray(env, 4);
    if (out == NULL) return NULL;
    (*env)->SetLongArrayRegion(env, out, 0, 4, values);
    return out;
}

/* ------------------------------------------------------------------ */
/* Embedding helpers                                                   */
/* ------------------------------------------------------------------ */

JNIEXPORT jfloatArray JNICALL
Java_io_latticedb_Native_hashEmbed(JNIEnv *env, jclass cls, jstring text,
                                   jint dimensions) {
    init_cache(env); (void)cls;
    if (dimensions <= 0 || dimensions > 65535) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    size_t len = 0;
    char *buf = jstring_to_utf8(env, text, &len);
    if ((*env)->ExceptionCheck(env)) return NULL;
    float *vector = NULL;
    uint32_t dims = 0;
    lattice_error rc = lattice_hash_embed(buf ? buf : "", len,
                                          (uint16_t)dimensions, &vector, &dims);
    free(buf);
    if (!check(env, rc)) return NULL;
    jfloatArray arr = (*env)->NewFloatArray(env, (jsize)dims);
    if (arr != NULL && dims > 0) {
        (*env)->SetFloatArrayRegion(env, arr, 0, (jsize)dims, vector);
    }
    lattice_hash_embed_free(vector, dims);
    return arr;
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_embeddingClientCreate(JNIEnv *env, jclass cls,
        jstring endpoint, jstring model, jint api_format, jstring api_key,
        jint timeout_ms) {
    init_cache(env); (void)cls;
    lattice_embedding_config config;
    memset(&config, 0, sizeof(config));
    config.endpoint = NULL;
    config.model = NULL;
    config.api_format = (lattice_embedding_api_format)api_format;
    config.api_key = NULL;
    config.timeout_ms = (uint32_t)(timeout_ms <= 0 ? 0 : timeout_ms);

    size_t dummy = 0;
    char *ep = endpoint ? jstring_to_utf8(env, endpoint, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(ep); return 0; }
    char *md = model ? jstring_to_utf8(env, model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(ep); free(md); return 0; }
    char *ak = api_key ? jstring_to_utf8(env, api_key, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(ep); free(md); free(ak); return 0; }
    config.endpoint = ep;
    config.model = md;
    config.api_key = ak;

    lattice_embedding_client *client = NULL;
    lattice_error rc = lattice_embedding_client_create(&config, &client);
    free(ep); free(md); free(ak);
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)client;
}

JNIEXPORT jfloatArray JNICALL
Java_io_latticedb_Native_embeddingClientEmbed(JNIEnv *env, jclass cls,
        jlong client_handle, jstring text) {
    init_cache(env); (void)cls;
    size_t len = 0;
    char *buf = jstring_to_utf8(env, text, &len);
    if ((*env)->ExceptionCheck(env)) return NULL;
    float *vector = NULL;
    uint32_t dims = 0;
    lattice_error rc = lattice_embedding_client_embed(
        (lattice_embedding_client *)(uintptr_t)client_handle, buf ? buf : "", len,
        &vector, &dims);
    free(buf);
    if (!check(env, rc)) return NULL;
    jfloatArray arr = (*env)->NewFloatArray(env, (jsize)dims);
    if (arr != NULL && dims > 0) {
        (*env)->SetFloatArrayRegion(env, arr, 0, (jsize)dims, vector);
    }
    lattice_hash_embed_free(vector, dims);
    return arr;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_embeddingClientFree(JNIEnv *env, jclass cls,
                                             jlong client_handle) {
    init_cache(env); (void)cls;
    if (client_handle == 0) return;
    lattice_embedding_client_free((lattice_embedding_client *)(uintptr_t)client_handle);
}

JNIEXPORT jlong JNICALL
Java_io_latticedb_Native_fork(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    lattice_database *forked = NULL;
    lattice_error rc = lattice_database_fork(
        (lattice_database *)(uintptr_t)db_handle, &forked);
    if (!check(env, rc)) return 0;
    return (jlong)(uintptr_t)forked;
}

/* ------------------------------------------------------------------ */
/* Personalized PageRank & GraphRAG Context Retrieval                  */
/* ------------------------------------------------------------------ */

static jobjectArray run_graph_ppr(JNIEnv *env, jlong handle, int is_txn,
                                  jlongArray seed_ids, jdoubleArray seed_weights,
                                  jdouble damping, jdouble epsilon,
                                  jint max_hops, jint max_results,
                                  jboolean penalize_hubs) {
    if (max_hops < 0 || max_hops > 65535 || max_results < 0) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    jsize count = seed_ids ? (*env)->GetArrayLength(env, seed_ids) : 0;
    if (seed_weights != NULL && (*env)->GetArrayLength(env, seed_weights) != count) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }

    lattice_node_id *ids_c = NULL;
    double *weights_c = NULL;
    if (count > 0) {
        ids_c = (lattice_node_id *)malloc(sizeof(lattice_node_id) * (size_t)count);
        if (ids_c == NULL) { throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY); return NULL; }
        jlong *tmp = (jlong *)malloc(sizeof(jlong) * (size_t)count);
        if (tmp == NULL) {
            free(ids_c);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return NULL;
        }
        (*env)->GetLongArrayRegion(env, seed_ids, 0, count, tmp);
        for (jsize i = 0; i < count; i++) ids_c[i] = (lattice_node_id)tmp[i];
        free(tmp);

        if (seed_weights != NULL) {
            weights_c = (double *)malloc(sizeof(double) * (size_t)count);
            if (weights_c == NULL) {
                free(ids_c);
                throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
                return NULL;
            }
            (*env)->GetDoubleArrayRegion(env, seed_weights, 0, count, weights_c);
        }
    }

    lattice_ppr_result *res = NULL;
    lattice_error rc;
    if (is_txn) {
        rc = lattice_graph_ppr_txn((lattice_txn *)(uintptr_t)handle,
            ids_c, weights_c, (size_t)count, (double)damping, (double)epsilon,
            (uint16_t)max_hops, (uint32_t)max_results, penalize_hubs ? true : false, &res);
    } else {
        rc = lattice_graph_ppr((lattice_database *)(uintptr_t)handle,
            ids_c, weights_c, (size_t)count, (double)damping, (double)epsilon,
            (uint16_t)max_hops, (uint32_t)max_results, penalize_hubs ? true : false, &res);
    }
    free(ids_c);
    free(weights_c);
    if (!check(env, rc)) return NULL;

    uint32_t n = res ? lattice_ppr_result_count(res) : 0;
    size_t alloc_n = n > 0 ? (size_t)n : 1;
    jlong *out_ids = (jlong *)malloc(sizeof(jlong) * alloc_n);
    jdouble *out_scores = (jdouble *)malloc(sizeof(jdouble) * alloc_n);
    jint *out_hops = (jint *)malloc(sizeof(jint) * alloc_n);
    jboolean *out_seeds = (jboolean *)malloc(sizeof(jboolean) * alloc_n);
    if (!out_ids || !out_scores || !out_hops || !out_seeds) {
        free(out_ids); free(out_scores); free(out_hops); free(out_seeds);
        lattice_ppr_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    for (uint32_t i = 0; i < n; i++) {
        lattice_node_id nid = 0;
        double score = 0.0;
        uint16_t hop = 0;
        bool is_seed = false;
        lattice_ppr_result_get(res, i, &nid, &score, &hop, &is_seed);
        out_ids[i] = (jlong)nid;
        out_scores[i] = (jdouble)score;
        out_hops[i] = (jint)hop;
        out_seeds[i] = is_seed ? JNI_TRUE : JNI_FALSE;
    }
    lattice_ppr_result_free(res);

    jlongArray j_ids = (*env)->NewLongArray(env, (jsize)n);
    jdoubleArray j_scores = (*env)->NewDoubleArray(env, (jsize)n);
    jintArray j_hops = (*env)->NewIntArray(env, (jsize)n);
    jbooleanArray j_seeds = (*env)->NewBooleanArray(env, (jsize)n);
    if (!j_ids || !j_scores || !j_hops || !j_seeds) {
        free(out_ids); free(out_scores); free(out_hops); free(out_seeds);
        return NULL;
    }
    if (n > 0) {
        (*env)->SetLongArrayRegion(env, j_ids, 0, (jsize)n, out_ids);
        (*env)->SetDoubleArrayRegion(env, j_scores, 0, (jsize)n, out_scores);
        (*env)->SetIntArrayRegion(env, j_hops, 0, (jsize)n, out_hops);
        (*env)->SetBooleanArrayRegion(env, j_seeds, 0, (jsize)n, out_seeds);
    }
    free(out_ids); free(out_scores); free(out_hops); free(out_seeds);

    jobjectArray out = (*env)->NewObjectArray(env, 4, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, j_ids);
    (*env)->SetObjectArrayElement(env, out, 1, j_scores);
    (*env)->SetObjectArrayElement(env, out, 2, j_hops);
    (*env)->SetObjectArrayElement(env, out, 3, j_seeds);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_graphPpr(JNIEnv *env, jclass cls, jlong db_handle,
                                  jlongArray seed_ids, jdoubleArray seed_weights,
                                  jdouble damping, jdouble epsilon,
                                  jint max_hops, jint max_results,
                                  jboolean penalize_hubs) {
    init_cache(env); (void)cls;
    return run_graph_ppr(env, db_handle, 0, seed_ids, seed_weights,
                         damping, epsilon, max_hops, max_results, penalize_hubs);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_graphPprTxn(JNIEnv *env, jclass cls, jlong txn_handle,
                                     jlongArray seed_ids, jdoubleArray seed_weights,
                                     jdouble damping, jdouble epsilon,
                                     jint max_hops, jint max_results,
                                     jboolean penalize_hubs) {
    init_cache(env); (void)cls;
    return run_graph_ppr(env, txn_handle, 1, seed_ids, seed_weights,
                         damping, epsilon, max_hops, max_results, penalize_hubs);
}

static jobjectArray run_retrieve_context(
        JNIEnv *env, jlong handle, int is_txn,
        jstring query, jfloatArray query_vec, jlongArray seeds,
        jstring fts_label, jstring fts_prop, jstring vec_label, jstring vec_prop,
        jboolean use_hash_embed, jdouble damping, jdouble epsilon,
        jint max_hops, jint max_nodes, jint max_tokens,
        jboolean penalize_hubs, jboolean active_only,
        jboolean has_as_of_ms, jlong as_of_ms,
        jlong recency_half_life_ms, jboolean has_reference_time_ms, jlong reference_time_ms,
        jstring recency_prop, jstring importance_prop, jdouble importance_weight,
        jboolean use_local_embed, jstring embed_model,
        jboolean use_local_rerank, jstring rerank_model, jstring rerank_prop,
        jboolean has_window_start, jlong window_start_ms,
        jboolean has_window_end, jlong window_end_ms, jboolean window_strict,
        jstring filter_prop, jobject filter_val) {
    size_t q_len = 0, dummy = 0;
    char *q_c = NULL, *fl_c = NULL, *fp_c = NULL, *vl_c = NULL, *vp_c = NULL;
    char *rp_c = NULL, *ip_c = NULL, *em_c = NULL, *rm_c = NULL, *rprop_c = NULL;
    char *fprop_c = NULL;
    lattice_value fval_c = {0};
    float *vec_c = NULL;
    lattice_node_id *seeds_c = NULL;

    q_c = query ? jstring_to_utf8(env, query, &q_len) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    fl_c = fts_label ? jstring_to_utf8(env, fts_label, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    fp_c = fts_prop ? jstring_to_utf8(env, fts_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    vl_c = vec_label ? jstring_to_utf8(env, vec_label, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    vp_c = vec_prop ? jstring_to_utf8(env, vec_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    rp_c = recency_prop ? jstring_to_utf8(env, recency_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    ip_c = importance_prop ? jstring_to_utf8(env, importance_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    em_c = embed_model ? jstring_to_utf8(env, embed_model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    rm_c = rerank_model ? jstring_to_utf8(env, rerank_model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    rprop_c = rerank_prop ? jstring_to_utf8(env, rerank_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    fprop_c = filter_prop ? jstring_to_utf8(env, filter_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_early;
    if (fprop_c != NULL && fprop_c[0] != '\0') {
        if (!fill_value(env, &fval_c, filter_val)) goto fail_early;
    }

    jsize v_dims = query_vec ? (*env)->GetArrayLength(env, query_vec) : 0;
    if (v_dims > 0) {
        vec_c = (float *)malloc(sizeof(float) * (size_t)v_dims);
        if (vec_c == NULL) {
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            goto fail_early;
        }
        (*env)->GetFloatArrayRegion(env, query_vec, 0, v_dims, vec_c);
    }

    jsize s_count = seeds ? (*env)->GetArrayLength(env, seeds) : 0;
    if (s_count > 0) {
        seeds_c = (lattice_node_id *)malloc(sizeof(lattice_node_id) * (size_t)s_count);
        jlong *tmp = (jlong *)malloc(sizeof(jlong) * (size_t)s_count);
        if (!seeds_c || !tmp) {
            free(tmp);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            goto fail_early;
        }
        (*env)->GetLongArrayRegion(env, seeds, 0, s_count, tmp);
        for (jsize i = 0; i < s_count; i++) seeds_c[i] = (lattice_node_id)tmp[i];
        free(tmp);
    }

    lattice_context_options_v4 opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(lattice_context_options_v4);
    opts.query_text = q_c;
    opts.query_text_len = q_len;
    opts.fts_label = fl_c;
    opts.fts_property = fp_c;
    opts.query_vector = vec_c;
    opts.query_vector_dims = (uint32_t)v_dims;
    opts.vector_label = vl_c;
    opts.vector_property = vp_c;
    opts.seed_node_ids = seeds_c;
    opts.seed_count = (size_t)s_count;
    opts.damping = (double)damping;
    opts.epsilon = (double)epsilon;
    opts.max_hops = (uint16_t)(max_hops < 0 ? 0 : max_hops);
    opts.max_nodes = (uint32_t)(max_nodes < 0 ? 0 : max_nodes);
    opts.max_tokens = (uint32_t)(max_tokens < 0 ? 0 : max_tokens);
    opts.penalize_hubs = penalize_hubs ? true : false;
    opts.use_hash_embed = use_hash_embed ? true : false;
    opts.active_only = active_only ? true : false;
    opts.has_as_of_ms = has_as_of_ms ? true : false;
    opts.as_of_ms = (int64_t)as_of_ms;
    opts.recency_half_life_ms = recency_half_life_ms > 0 ? (uint64_t)recency_half_life_ms : 0;
    opts.has_reference_time_ms = has_reference_time_ms ? true : false;
    opts.reference_time_ms = (int64_t)reference_time_ms;
    opts.recency_property = rp_c;
    opts.importance_property = ip_c;
    opts.importance_weight = (double)importance_weight;
    opts.use_local_embed = use_local_embed ? true : false;
    opts.embed_model = em_c;
    opts.use_local_rerank = use_local_rerank ? true : false;
    opts.rerank_model = rm_c;
    opts.rerank_property = rprop_c;
    opts.has_window_start = has_window_start ? true : false;
    opts.window_start_ms = (int64_t)window_start_ms;
    opts.has_window_end = has_window_end ? true : false;
    opts.window_end_ms = (int64_t)window_end_ms;
    opts.window_strict = window_strict ? true : false;
    opts.filter_property = fprop_c;
    opts.filter_value = fval_c;

    lattice_context_result *res = NULL;
    lattice_error rc;
    if (is_txn) {
        rc = lattice_retrieve_context_txn_v4((lattice_txn *)(uintptr_t)handle, &opts, &res);
    } else {
        rc = lattice_retrieve_context_v4((lattice_database *)(uintptr_t)handle, &opts, &res);
    }

    release_value_tree(&fval_c);
    free(seeds_c); free(vec_c);
    free(q_c); free(fl_c); free(fp_c); free(vl_c); free(vp_c);
    free(rp_c); free(ip_c); free(em_c); free(rm_c); free(rprop_c);
    free(fprop_c);
    if (!check(env, rc)) return NULL;
    goto decode_result;

fail_early:
    release_value_tree(&fval_c);
    free(seeds_c); free(vec_c);
    free(q_c); free(fl_c); free(fp_c); free(vl_c); free(vp_c);
    free(rp_c); free(ip_c); free(em_c); free(rm_c); free(rprop_c);
    free(fprop_c);
    return NULL;

decode_result:

    uint32_t n_nodes = lattice_context_result_node_count(res);
    size_t an = n_nodes > 0 ? (size_t)n_nodes : 1;
    jlong *n_ids = (jlong *)malloc(sizeof(jlong) * an);
    jdouble *n_scores = (jdouble *)malloc(sizeof(jdouble) * an);
    jint *n_hops = (jint *)malloc(sizeof(jint) * an);
    jboolean *n_seeds = (jboolean *)malloc(sizeof(jboolean) * an);

    uint32_t n_edges = lattice_context_result_edge_count(res);
    size_t ae = n_edges > 0 ? (size_t)n_edges : 1;
    jlong *e_ids = (jlong *)malloc(sizeof(jlong) * ae);
    jlong *e_srcs = (jlong *)malloc(sizeof(jlong) * ae);
    jlong *e_tgts = (jlong *)malloc(sizeof(jlong) * ae);

    if (!n_ids || !n_scores || !n_hops || !n_seeds || !e_ids || !e_srcs || !e_tgts) {
        free(n_ids); free(n_scores); free(n_hops); free(n_seeds);
        free(e_ids); free(e_srcs); free(e_tgts);
        lattice_context_result_free(res);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    for (uint32_t i = 0; i < n_nodes; i++) {
        lattice_node_id nid = 0;
        double score = 0.0;
        uint16_t hop = 0;
        bool is_seed = false;
        lattice_context_result_get_node(res, i, &nid, &score, &hop, &is_seed);
        n_ids[i] = (jlong)nid;
        n_scores[i] = (jdouble)score;
        n_hops[i] = (jint)hop;
        n_seeds[i] = is_seed ? JNI_TRUE : JNI_FALSE;
    }

    jobjectArray j_etypes = (*env)->NewObjectArray(env, (jsize)n_edges, CLS_STRING, NULL);
    for (uint32_t i = 0; i < n_edges; i++) {
        lattice_edge_id eid = 0;
        lattice_node_id src = 0, tgt = 0;
        const char *et = NULL;
        uint32_t et_len = 0;
        lattice_context_result_get_edge(res, i, &eid, &src, &tgt, &et, &et_len);
        e_ids[i] = (jlong)eid;
        e_srcs[i] = (jlong)src;
        e_tgts[i] = (jlong)tgt;
        if (j_etypes != NULL) {
            jstring js = utf8_to_jstring(env, et ? et : "", (size_t)et_len);
            (*env)->SetObjectArrayElement(env, j_etypes, (jsize)i, js);
            if (js) (*env)->DeleteLocalRef(env, js);
        }
    }

    const char *text_ptr = NULL, *json_ptr = NULL;
    size_t text_len = 0, json_len = 0;
    uint32_t est_tokens = 0;
    bool is_trunc = false;
    lattice_context_result_text(res, &text_ptr, &text_len);
    lattice_context_result_json(res, &json_ptr, &json_len);
    lattice_context_result_stats(res, &est_tokens, &is_trunc);

    jstring j_text = utf8_to_jstring(env, text_ptr ? text_ptr : "", text_len);
    jstring j_json = utf8_to_jstring(env, json_ptr ? json_ptr : "{}", json_len);
    lattice_context_result_free(res);

    jlongArray j_nids = (*env)->NewLongArray(env, (jsize)n_nodes);
    jdoubleArray j_nscores = (*env)->NewDoubleArray(env, (jsize)n_nodes);
    jintArray j_nhops = (*env)->NewIntArray(env, (jsize)n_nodes);
    jbooleanArray j_nseeds = (*env)->NewBooleanArray(env, (jsize)n_nodes);
    if (n_nodes > 0 && j_nids && j_nscores && j_nhops && j_nseeds) {
        (*env)->SetLongArrayRegion(env, j_nids, 0, (jsize)n_nodes, n_ids);
        (*env)->SetDoubleArrayRegion(env, j_nscores, 0, (jsize)n_nodes, n_scores);
        (*env)->SetIntArrayRegion(env, j_nhops, 0, (jsize)n_nodes, n_hops);
        (*env)->SetBooleanArrayRegion(env, j_nseeds, 0, (jsize)n_nodes, n_seeds);
    }

    jlongArray j_eids = (*env)->NewLongArray(env, (jsize)n_edges);
    jlongArray j_esrcs = (*env)->NewLongArray(env, (jsize)n_edges);
    jlongArray j_etgts = (*env)->NewLongArray(env, (jsize)n_edges);
    if (n_edges > 0 && j_eids && j_esrcs && j_etgts) {
        (*env)->SetLongArrayRegion(env, j_eids, 0, (jsize)n_edges, e_ids);
        (*env)->SetLongArrayRegion(env, j_esrcs, 0, (jsize)n_edges, e_srcs);
        (*env)->SetLongArrayRegion(env, j_etgts, 0, (jsize)n_edges, e_tgts);
    }

    free(n_ids); free(n_scores); free(n_hops); free(n_seeds);
    free(e_ids); free(e_srcs); free(e_tgts);

    jobject j_tokens = (*env)->NewObject(env, CLS_INTEGER, MID_INT_INIT, (jint)est_tokens);
    jobject j_trunc = (*env)->NewObject(env, CLS_BOOL, MID_BOOL_INIT, is_trunc ? JNI_TRUE : JNI_FALSE);

    jobjectArray out = (*env)->NewObjectArray(env, 12, CLS_OBJECT, NULL);
    if (out == NULL) return NULL;
    (*env)->SetObjectArrayElement(env, out, 0, j_nids);
    (*env)->SetObjectArrayElement(env, out, 1, j_nscores);
    (*env)->SetObjectArrayElement(env, out, 2, j_nhops);
    (*env)->SetObjectArrayElement(env, out, 3, j_nseeds);
    (*env)->SetObjectArrayElement(env, out, 4, j_eids);
    (*env)->SetObjectArrayElement(env, out, 5, j_esrcs);
    (*env)->SetObjectArrayElement(env, out, 6, j_etgts);
    (*env)->SetObjectArrayElement(env, out, 7, j_etypes);
    (*env)->SetObjectArrayElement(env, out, 8, j_text);
    (*env)->SetObjectArrayElement(env, out, 9, j_json);
    (*env)->SetObjectArrayElement(env, out, 10, j_tokens);
    (*env)->SetObjectArrayElement(env, out, 11, j_trunc);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_retrieveContext(
        JNIEnv *env, jclass cls, jlong db_handle,
        jstring query, jfloatArray query_vec, jlongArray seeds,
        jstring fts_label, jstring fts_prop, jstring vec_label, jstring vec_prop,
        jboolean use_hash_embed, jdouble damping, jdouble epsilon,
        jint max_hops, jint max_nodes, jint max_tokens,
        jboolean penalize_hubs, jboolean active_only,
        jboolean has_as_of_ms, jlong as_of_ms,
        jlong recency_half_life_ms, jboolean has_reference_time_ms, jlong reference_time_ms,
        jstring recency_prop, jstring importance_prop, jdouble importance_weight,
        jboolean use_local_embed, jstring embed_model,
        jboolean use_local_rerank, jstring rerank_model, jstring rerank_prop,
        jboolean has_window_start, jlong window_start_ms,
        jboolean has_window_end, jlong window_end_ms, jboolean window_strict,
        jstring filter_prop, jobject filter_val) {
    init_cache(env); (void)cls;
    return run_retrieve_context(env, db_handle, 0, query, query_vec, seeds,
        fts_label, fts_prop, vec_label, vec_prop, use_hash_embed, damping, epsilon,
        max_hops, max_nodes, max_tokens, penalize_hubs, active_only, has_as_of_ms, as_of_ms,
        recency_half_life_ms, has_reference_time_ms, reference_time_ms,
        recency_prop, importance_prop, importance_weight,
        use_local_embed, embed_model, use_local_rerank, rerank_model, rerank_prop,
        has_window_start, window_start_ms, has_window_end, window_end_ms, window_strict,
        filter_prop, filter_val);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_retrieveContextTxn(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jstring query, jfloatArray query_vec, jlongArray seeds,
        jstring fts_label, jstring fts_prop, jstring vec_label, jstring vec_prop,
        jboolean use_hash_embed, jdouble damping, jdouble epsilon,
        jint max_hops, jint max_nodes, jint max_tokens,
        jboolean penalize_hubs, jboolean active_only,
        jboolean has_as_of_ms, jlong as_of_ms,
        jlong recency_half_life_ms, jboolean has_reference_time_ms, jlong reference_time_ms,
        jstring recency_prop, jstring importance_prop, jdouble importance_weight,
        jboolean use_local_embed, jstring embed_model,
        jboolean use_local_rerank, jstring rerank_model, jstring rerank_prop,
        jboolean has_window_start, jlong window_start_ms,
        jboolean has_window_end, jlong window_end_ms, jboolean window_strict,
        jstring filter_prop, jobject filter_val) {
    init_cache(env); (void)cls;
    return run_retrieve_context(env, txn_handle, 1, query, query_vec, seeds,
        fts_label, fts_prop, vec_label, vec_prop, use_hash_embed, damping, epsilon,
        max_hops, max_nodes, max_tokens, penalize_hubs, active_only, has_as_of_ms, as_of_ms,
        recency_half_life_ms, has_reference_time_ms, reference_time_ms,
        recency_prop, importance_prop, importance_weight,
        use_local_embed, embed_model, use_local_rerank, rerank_model, rerank_prop,
        has_window_start, window_start_ms, has_window_end, window_end_ms, window_strict,
        filter_prop, filter_val);
}

/* ------------------------------------------------------------------ */
/* Fork Diff/Merge & Engine Observability                              */
/* ------------------------------------------------------------------ */

JNIEXPORT jstring JNICALL
Java_io_latticedb_Native_diffJson(JNIEnv *env, jclass cls, jlong branch_handle, jlong base_handle) {
    init_cache(env); (void)cls;
    char *json_out = NULL;
    size_t len_out = 0;
    lattice_error rc = lattice_database_diff_json(
        (lattice_database *)(uintptr_t)branch_handle,
        (lattice_database *)(uintptr_t)base_handle,
        &json_out,
        &len_out
    );
    if (!check(env, rc)) {
        if (json_out) lattice_free_string(json_out);
        return NULL;
    }
    jstring result = utf8_to_jstring(env, json_out ? json_out : "{}", len_out);
    if (json_out) lattice_free_string(json_out);
    return result;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_mergeFork(JNIEnv *env, jclass cls, jlong target_handle, jlong fork_handle) {
    init_cache(env); (void)cls;
    lattice_merge_stats stats;
    memset(&stats, 0, sizeof(stats));
    lattice_error rc = lattice_database_merge_fork(
        (lattice_database *)(uintptr_t)target_handle,
        (lattice_database *)(uintptr_t)fork_handle,
        &stats
    );
    if (!check(env, rc)) return NULL;
    jlong vals[6] = {
        (jlong)stats.nodes_added,
        (jlong)stats.nodes_modified,
        (jlong)stats.nodes_deleted,
        (jlong)stats.edges_added,
        (jlong)stats.edges_modified,
        (jlong)stats.edges_deleted
    };
    jlongArray out = (*env)->NewLongArray(env, 6);
    if (out != NULL) {
        (*env)->SetLongArrayRegion(env, out, 0, 6, vals);
    }
    return out;
}

JNIEXPORT jstring JNICALL
Java_io_latticedb_Native_metricsJson(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    char *json_out = NULL;
    size_t len_out = 0;
    lattice_error rc = lattice_database_metrics_json(
        (lattice_database *)(uintptr_t)db_handle,
        &json_out,
        &len_out
    );
    if (!check(env, rc)) {
        if (json_out) lattice_free_string(json_out);
        return NULL;
    }
    jstring result = utf8_to_jstring(env, json_out ? json_out : "{}", len_out);
    if (json_out) lattice_free_string(json_out);
    return result;
}

JNIEXPORT jstring JNICALL
Java_io_latticedb_Native_metricsPrometheus(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    char *text_out = NULL;
    size_t len_out = 0;
    lattice_error rc = lattice_database_metrics_prometheus(
        (lattice_database *)(uintptr_t)db_handle,
        &text_out,
        &len_out
    );
    if (!check(env, rc)) {
        if (text_out) lattice_free_string(text_out);
        return NULL;
    }
    jstring result = utf8_to_jstring(env, text_out ? text_out : "", len_out);
    if (text_out) lattice_free_string(text_out);
    return result;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_metricsReset(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    lattice_error rc = lattice_database_metrics_reset(
        (lattice_database *)(uintptr_t)db_handle
    );
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_setSlowQueryThresholdMicros(
        JNIEnv *env, jclass cls, jlong db_handle, jlong threshold_us) {
    init_cache(env); (void)cls;
    lattice_error rc = lattice_database_set_slow_query_threshold_us(
        (lattice_database *)(uintptr_t)db_handle,
        (uint64_t)threshold_us
    );
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_clearSlowQueries(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    lattice_error rc = lattice_database_clear_slow_queries(
        (lattice_database *)(uintptr_t)db_handle
    );
    check(env, rc);
}

/* ------------------------------------------------------------------ */
/* Native GGUF Local Embeddings & Cross-Encoder Reranking              */
/* ------------------------------------------------------------------ */

JNIEXPORT jfloatArray JNICALL
Java_io_latticedb_Native_localEmbed(JNIEnv *env, jclass cls, jstring text, jstring model) {
    init_cache(env); (void)cls;
    size_t t_len = 0, dummy = 0;
    char *t_c = text ? jstring_to_utf8(env, text, &t_len) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(t_c); return NULL; }
    char *m_c = model ? jstring_to_utf8(env, model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(t_c); free(m_c); return NULL; }

    float *vec = NULL;
    uint32_t dims = 0;
    lattice_error rc = lattice_local_embed(t_c ? t_c : "", t_len, m_c, &vec, &dims);
    free(t_c);
    free(m_c);
    if (!check(env, rc)) return NULL;

    jfloatArray out = (*env)->NewFloatArray(env, (jsize)dims);
    if (out != NULL && dims > 0 && vec != NULL) {
        (*env)->SetFloatArrayRegion(env, out, 0, (jsize)dims, vec);
    }
    if (vec != NULL) lattice_hash_embed_free(vec, dims);
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_localEmbedBatch(JNIEnv *env, jclass cls, jobjectArray texts, jstring model) {
    init_cache(env); (void)cls;
    jsize n = texts ? (*env)->GetArrayLength(env, texts) : 0;
    size_t dummy = 0;
    char *m_c = model ? jstring_to_utf8(env, model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(m_c); return NULL; }

    if (n == 0) {
        free(m_c);
        jfloatArray empty_f = (*env)->NewFloatArray(env, 0);
        jobject zero_i = (*env)->NewObject(env, CLS_INTEGER, MID_INT_INIT, 0);
        jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
        if (out) {
            (*env)->SetObjectArrayElement(env, out, 0, empty_f);
            (*env)->SetObjectArrayElement(env, out, 1, zero_i);
        }
        return out;
    }

    char **c_texts = (char **)calloc((size_t)n, sizeof(char *));
    size_t *c_lens = (size_t *)calloc((size_t)n, sizeof(size_t));
    if (!c_texts || !c_lens) {
        free(c_texts); free(c_lens); free(m_c);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    for (jsize i = 0; i < n; i++) {
        jstring js = (jstring)(*env)->GetObjectArrayElement(env, texts, i);
        if (js != NULL) {
            c_texts[i] = jstring_to_utf8(env, js, &c_lens[i]);
            (*env)->DeleteLocalRef(env, js);
            if ((*env)->ExceptionCheck(env)) {
                for (jsize k = 0; k <= i; k++) free(c_texts[k]);
                free(c_texts); free(c_lens); free(m_c);
                return NULL;
            }
        } else {
            c_texts[i] = (char *)calloc(1, 1);
            c_lens[i] = 0;
        }
    }

    float *flat = NULL;
    uint32_t dims = 0;
    lattice_error rc = lattice_local_embed_batch(
        (const char *const *)c_texts, c_lens, (size_t)n, m_c, &flat, &dims);

    for (jsize i = 0; i < n; i++) free(c_texts[i]);
    free(c_texts); free(c_lens); free(m_c);
    if (!check(env, rc)) return NULL;

    uint32_t total = (uint32_t)n * dims;
    jfloatArray j_flat = (*env)->NewFloatArray(env, (jsize)total);
    if (j_flat != NULL && total > 0 && flat != NULL) {
        (*env)->SetFloatArrayRegion(env, j_flat, 0, (jsize)total, flat);
    }
    if (flat != NULL) lattice_hash_embed_free(flat, total);

    jobject j_dims = (*env)->NewObject(env, CLS_INTEGER, MID_INT_INIT, (jint)dims);
    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out != NULL) {
        (*env)->SetObjectArrayElement(env, out, 0, j_flat);
        (*env)->SetObjectArrayElement(env, out, 1, j_dims);
    }
    return out;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_localEmbedInfo(JNIEnv *env, jclass cls, jstring model, jboolean pull_if_missing) {
    init_cache(env); (void)cls;
    size_t dummy = 0;
    char *m_c = model ? jstring_to_utf8(env, model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(m_c); return NULL; }

    uint32_t dims = 0;
    char *backend = NULL;
    char *path = NULL;
    lattice_error rc = lattice_local_embed_info(
        m_c, pull_if_missing ? true : false, &dims, &backend, &path);
    free(m_c);
    if (!check(env, rc)) {
        if (backend) lattice_free_string(backend);
        if (path) lattice_free_string(path);
        return NULL;
    }

    jobject j_dims = (*env)->NewObject(env, CLS_INTEGER, MID_INT_INIT, (jint)dims);
    jstring j_backend = utf8_to_jstring(env, backend ? backend : "", backend ? strlen(backend) : 0);
    jstring j_path = utf8_to_jstring(env, path ? path : "", path ? strlen(path) : 0);
    if (backend) lattice_free_string(backend);
    if (path) lattice_free_string(path);

    jobjectArray out = (*env)->NewObjectArray(env, 3, CLS_OBJECT, NULL);
    if (out != NULL) {
        (*env)->SetObjectArrayElement(env, out, 0, j_dims);
        (*env)->SetObjectArrayElement(env, out, 1, j_backend);
        (*env)->SetObjectArrayElement(env, out, 2, j_path);
    }
    return out;
}

JNIEXPORT jfloatArray JNICALL
Java_io_latticedb_Native_localRerank(JNIEnv *env, jclass cls, jstring query, jobjectArray docs, jstring model) {
    init_cache(env); (void)cls;
    jsize n = docs ? (*env)->GetArrayLength(env, docs) : 0;
    if (n == 0) {
        return (*env)->NewFloatArray(env, 0);
    }

    size_t q_len = 0, dummy = 0;
    char *q_c = query ? jstring_to_utf8(env, query, &q_len) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(q_c); return NULL; }
    char *m_c = model ? jstring_to_utf8(env, model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(q_c); free(m_c); return NULL; }

    char **c_docs = (char **)calloc((size_t)n, sizeof(char *));
    size_t *c_lens = (size_t *)calloc((size_t)n, sizeof(size_t));
    float *scores = (float *)calloc((size_t)n, sizeof(float));
    if (!c_docs || !c_lens || !scores) {
        free(c_docs); free(c_lens); free(scores); free(q_c); free(m_c);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    for (jsize i = 0; i < n; i++) {
        jstring js = (jstring)(*env)->GetObjectArrayElement(env, docs, i);
        if (js != NULL) {
            c_docs[i] = jstring_to_utf8(env, js, &c_lens[i]);
            (*env)->DeleteLocalRef(env, js);
            if ((*env)->ExceptionCheck(env)) {
                for (jsize k = 0; k <= i; k++) free(c_docs[k]);
                free(c_docs); free(c_lens); free(scores); free(q_c); free(m_c);
                return NULL;
            }
        } else {
            c_docs[i] = (char *)calloc(1, 1);
            c_lens[i] = 0;
        }
    }

    lattice_error rc = lattice_local_rerank(
        q_c ? q_c : "", q_len, (const char *const *)c_docs, c_lens, (size_t)n, m_c, scores);

    for (jsize i = 0; i < n; i++) free(c_docs[i]);
    free(c_docs); free(c_lens); free(q_c); free(m_c);
    if (!check(env, rc)) {
        free(scores);
        return NULL;
    }

    jfloatArray out = (*env)->NewFloatArray(env, n);
    if (out != NULL) {
        (*env)->SetFloatArrayRegion(env, out, 0, n, scores);
    }
    free(scores);
    return out;
}

/* ------------------------------------------------------------------ */
/* Batched Node & Edge Writes                                          */
/* ------------------------------------------------------------------ */

static void free_prop_entries(lattice_property_entry *entries, uint32_t count) {
    if (entries == NULL) return;
    for (uint32_t i = 0; i < count; i++) {
        free((void *)entries[i].key);
        free_value_tree(&entries[i].value);
    }
    free(entries);
}

static int build_prop_entries(
        JNIEnv *env,
        jobjectArray keys_arr,
        jobjectArray vals_arr,
        lattice_property_entry **out_entries,
        uint32_t *out_count) {
    *out_entries = NULL;
    *out_count = 0;
    jsize count = keys_arr ? (*env)->GetArrayLength(env, keys_arr) : 0;
    if (count == 0) return 1;

    lattice_property_entry *entries = (lattice_property_entry *)calloc((size_t)count, sizeof(lattice_property_entry));
    if (entries == NULL) {
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return 0;
    }

    for (jsize i = 0; i < count; i++) {
        jstring jk = (jstring)(*env)->GetObjectArrayElement(env, keys_arr, i);
        jobject jv = vals_arr ? (*env)->GetObjectArrayElement(env, vals_arr, i) : NULL;
        size_t dummy = 0;
        char *k_c = jk ? jstring_to_utf8(env, jk, &dummy) : NULL;
        if (jk) (*env)->DeleteLocalRef(env, jk);
        if ((*env)->ExceptionCheck(env) || k_c == NULL) {
            if (jv) (*env)->DeleteLocalRef(env, jv);
            free(k_c);
            free_prop_entries(entries, (uint32_t)i);
            return 0;
        }
        entries[i].key = k_c;
        int ok = fill_value(env, &entries[i].value, jv);
        if (jv) (*env)->DeleteLocalRef(env, jv);
        if (!ok || (*env)->ExceptionCheck(env)) {
            free((void *)entries[i].key);
            free_prop_entries(entries, (uint32_t)i);
            return 0;
        }
    }

    *out_entries = entries;
    *out_count = (uint32_t)count;
    return 1;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_batchInsertNodes(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jobjectArray labels_2d, jobjectArray prop_keys_2d, jobjectArray prop_vals_2d) {
    init_cache(env); (void)cls;
    jsize n = labels_2d ? (*env)->GetArrayLength(env, labels_2d) : 0;
    if (n == 0) {
        return (*env)->NewLongArray(env, 0);
    }

    lattice_node_spec *specs = (lattice_node_spec *)calloc((size_t)n, sizeof(lattice_node_spec));
    char ***label_ptrs = (char ***)calloc((size_t)n, sizeof(char **));
    lattice_property_entry **prop_ptrs = (lattice_property_entry **)calloc((size_t)n, sizeof(lattice_property_entry *));
    lattice_node_id *out_ids = (lattice_node_id *)calloc((size_t)n, sizeof(lattice_node_id));
    if (!specs || !label_ptrs || !prop_ptrs || !out_ids) {
        free(specs); free(label_ptrs); free(prop_ptrs); free(out_ids);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    int ok = 1;
    for (jsize i = 0; i < n && ok; i++) {
        jobjectArray row_labels = (jobjectArray)(*env)->GetObjectArrayElement(env, labels_2d, i);
        jsize lc = row_labels ? (*env)->GetArrayLength(env, row_labels) : 0;
        if (lc > 0) {
            label_ptrs[i] = (char **)calloc((size_t)lc, sizeof(char *));
            if (label_ptrs[i] == NULL) {
                if (row_labels) (*env)->DeleteLocalRef(env, row_labels);
                throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
                ok = 0;
                break;
            }
            for (jsize j = 0; j < lc; j++) {
                jstring jl = (jstring)(*env)->GetObjectArrayElement(env, row_labels, j);
                size_t dummy = 0;
                label_ptrs[i][j] = jl ? jstring_to_utf8(env, jl, &dummy) : NULL;
                if (jl) (*env)->DeleteLocalRef(env, jl);
                if ((*env)->ExceptionCheck(env)) { ok = 0; break; }
            }
            specs[i].labels = (const char *const *)label_ptrs[i];
            specs[i].label_count = (uint32_t)lc;
        }
        if (row_labels) (*env)->DeleteLocalRef(env, row_labels);
        if (!ok) break;

        jobjectArray row_keys = prop_keys_2d ? (jobjectArray)(*env)->GetObjectArrayElement(env, prop_keys_2d, i) : NULL;
        jobjectArray row_vals = prop_vals_2d ? (jobjectArray)(*env)->GetObjectArrayElement(env, prop_vals_2d, i) : NULL;
        uint32_t pc = 0;
        ok = build_prop_entries(env, row_keys, row_vals, &prop_ptrs[i], &pc);
        if (row_keys) (*env)->DeleteLocalRef(env, row_keys);
        if (row_vals) (*env)->DeleteLocalRef(env, row_vals);
        specs[i].properties = prop_ptrs[i];
        specs[i].property_count = pc;
    }

    uint32_t created = 0;
    lattice_error rc = LATTICE_OK;
    if (ok) {
        rc = lattice_batch_insert_nodes(
            (lattice_txn *)(uintptr_t)txn_handle,
            specs, (uint32_t)n, out_ids, &created);
    }

    for (jsize i = 0; i < n; i++) {
        if (label_ptrs[i] != NULL) {
            for (uint32_t j = 0; j < specs[i].label_count; j++) {
                free(label_ptrs[i][j]);
            }
            free(label_ptrs[i]);
        }
        free_prop_entries(prop_ptrs[i], specs[i].property_count);
    }
    free(label_ptrs);
    free(prop_ptrs);
    free(specs);

    if (!ok || !check(env, rc)) {
        free(out_ids);
        return NULL;
    }

    jlongArray j_out = (*env)->NewLongArray(env, (jsize)created);
    if (j_out != NULL && created > 0) {
        jlong *tmp = (jlong *)malloc(sizeof(jlong) * (size_t)created);
        if (tmp == NULL) {
            free(out_ids);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return NULL;
        }
        for (uint32_t i = 0; i < created; i++) tmp[i] = (jlong)out_ids[i];
        (*env)->SetLongArrayRegion(env, j_out, 0, (jsize)created, tmp);
        free(tmp);
    }
    free(out_ids);
    return j_out;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_batchInsertEdges(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jlongArray sources, jlongArray targets, jobjectArray types,
        jobjectArray prop_keys_2d, jobjectArray prop_vals_2d) {
    init_cache(env); (void)cls;
    jsize n = types ? (*env)->GetArrayLength(env, types) : 0;
    if (n == 0) {
        return (*env)->NewLongArray(env, 0);
    }

    jlong *src_buf = (jlong *)malloc(sizeof(jlong) * (size_t)n);
    jlong *tgt_buf = (jlong *)malloc(sizeof(jlong) * (size_t)n);
    lattice_edge_spec *specs = (lattice_edge_spec *)calloc((size_t)n, sizeof(lattice_edge_spec));
    char **type_ptrs = (char **)calloc((size_t)n, sizeof(char *));
    lattice_property_entry **prop_ptrs = (lattice_property_entry **)calloc((size_t)n, sizeof(lattice_property_entry *));
    lattice_edge_id *out_ids = (lattice_edge_id *)calloc((size_t)n, sizeof(lattice_edge_id));
    if (!src_buf || !tgt_buf || !specs || !type_ptrs || !prop_ptrs || !out_ids) {
        free(src_buf); free(tgt_buf); free(specs); free(type_ptrs); free(prop_ptrs); free(out_ids);
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    (*env)->GetLongArrayRegion(env, sources, 0, n, src_buf);
    (*env)->GetLongArrayRegion(env, targets, 0, n, tgt_buf);

    int ok = 1;
    for (jsize i = 0; i < n && ok; i++) {
        specs[i].source = (lattice_node_id)src_buf[i];
        specs[i].target = (lattice_node_id)tgt_buf[i];
        jstring jt = (jstring)(*env)->GetObjectArrayElement(env, types, i);
        size_t dummy = 0;
        type_ptrs[i] = jt ? jstring_to_utf8(env, jt, &dummy) : NULL;
        if (jt) (*env)->DeleteLocalRef(env, jt);
        if ((*env)->ExceptionCheck(env)) { ok = 0; break; }
        specs[i].edge_type = type_ptrs[i] ? type_ptrs[i] : "";

        jobjectArray row_keys = prop_keys_2d ? (jobjectArray)(*env)->GetObjectArrayElement(env, prop_keys_2d, i) : NULL;
        jobjectArray row_vals = prop_vals_2d ? (jobjectArray)(*env)->GetObjectArrayElement(env, prop_vals_2d, i) : NULL;
        uint32_t pc = 0;
        ok = build_prop_entries(env, row_keys, row_vals, &prop_ptrs[i], &pc);
        if (row_keys) (*env)->DeleteLocalRef(env, row_keys);
        if (row_vals) (*env)->DeleteLocalRef(env, row_vals);
        specs[i].properties = prop_ptrs[i];
        specs[i].property_count = pc;
    }
    free(src_buf);
    free(tgt_buf);

    uint32_t created = 0;
    lattice_error rc = LATTICE_OK;
    if (ok) {
        rc = lattice_batch_insert_edges(
            (lattice_txn *)(uintptr_t)txn_handle,
            specs, (uint32_t)n, out_ids, &created);
    }

    for (jsize i = 0; i < n; i++) {
        free(type_ptrs[i]);
        free_prop_entries(prop_ptrs[i], specs[i].property_count);
    }
    free(type_ptrs);
    free(prop_ptrs);
    free(specs);

    if (!ok || !check(env, rc)) {
        free(out_ids);
        return NULL;
    }

    jlongArray j_out = (*env)->NewLongArray(env, (jsize)created);
    if (j_out != NULL && created > 0) {
        jlong *tmp = (jlong *)malloc(sizeof(jlong) * (size_t)created);
        if (tmp == NULL) {
            free(out_ids);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            return NULL;
        }
        for (uint32_t i = 0; i < created; i++) tmp[i] = (jlong)out_ids[i];
        (*env)->SetLongArrayRegion(env, j_out, 0, (jsize)created, tmp);
        free(tmp);
    }
    free(out_ids);
    return j_out;
}

/* ------------------------------------------------------------------ */
/* Keyed Node Upsert, Temporal Edge Assertion & Provenance Closure     */
/* ------------------------------------------------------------------ */

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_nodeUpsertByKey(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jstring label, jstring key_property, jobject key_value,
        jobjectArray prop_keys, jobjectArray prop_vals) {
    init_cache(env); (void)cls;
    size_t dummy = 0;
    char *lbl_c = label ? jstring_to_utf8(env, label, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(lbl_c); return NULL; }
    char *kp_c = key_property ? jstring_to_utf8(env, key_property, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(lbl_c); free(kp_c); return NULL; }

    lattice_value kv_c = {0};
    if (!fill_value(env, &kv_c, key_value)) {
        free(lbl_c); free(kp_c);
        return NULL;
    }

    lattice_property_entry *entries = NULL;
    uint32_t prop_count = 0;
    if (!build_prop_entries(env, prop_keys, prop_vals, &entries, &prop_count)) {
        release_value_tree(&kv_c);
        free(lbl_c); free(kp_c);
        return NULL;
    }

    lattice_node_id node_id = 0;
    bool created = false;
    lattice_error rc = lattice_node_upsert_by_key(
        (lattice_txn *)(uintptr_t)txn_handle,
        lbl_c, kp_c, &kv_c, entries, prop_count, &node_id, &created);

    free_prop_entries(entries, prop_count);
    release_value_tree(&kv_c);
    free(lbl_c);
    free(kp_c);
    if (!check(env, rc)) return NULL;

    jlong vals[2] = { (jlong)node_id, created ? 1 : 0 };
    jlongArray out = (*env)->NewLongArray(env, 2);
    if (out != NULL) {
        (*env)->SetLongArrayRegion(env, out, 0, 2, vals);
    }
    return out;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_edgeAssertTemporal(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jlong source_id, jlong target_id, jstring edge_type, jlong valid_from_ms,
        jobjectArray prop_keys, jobjectArray prop_vals,
        jboolean disable_supersede_active, jboolean disable_coalesce_same_target,
        jstring valid_from_key, jstring valid_to_key) {
    init_cache(env); (void)cls;
    size_t dummy = 0;
    char *et_c = NULL, *vf_c = NULL, *vt_c = NULL;
    lattice_property_entry *entries = NULL;
    uint32_t prop_count = 0;

    et_c = edge_type ? jstring_to_utf8(env, edge_type, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_eat;
    vf_c = valid_from_key ? jstring_to_utf8(env, valid_from_key, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_eat;
    vt_c = valid_to_key ? jstring_to_utf8(env, valid_to_key, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_eat;

    if (!build_prop_entries(env, prop_keys, prop_vals, &entries, &prop_count)) {
        goto fail_eat;
    }

    lattice_temporal_edge_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(lattice_temporal_edge_options);
    opts.source_id = (lattice_node_id)source_id;
    opts.target_id = (lattice_node_id)target_id;
    opts.edge_type = et_c;
    opts.valid_from_ms = (int64_t)valid_from_ms;
    opts.properties = entries;
    opts.property_count = prop_count;
    opts.disable_supersede_active = disable_supersede_active ? true : false;
    opts.disable_coalesce_same_target = disable_coalesce_same_target ? true : false;
    opts.valid_from_key = vf_c;
    opts.valid_to_key = vt_c;

    lattice_edge_id edge_id = 0;
    uint32_t superseded_count = 0;
    lattice_error rc = lattice_edge_assert_temporal(
        (lattice_txn *)(uintptr_t)txn_handle, &opts, &edge_id, &superseded_count);

    free_prop_entries(entries, prop_count);
    free(et_c); free(vf_c); free(vt_c);
    if (!check(env, rc)) return NULL;

    jlong vals[2] = { (jlong)edge_id, (jlong)superseded_count };
    jlongArray out = (*env)->NewLongArray(env, 2);
    if (out != NULL) {
        (*env)->SetLongArrayRegion(env, out, 0, 2, vals);
    }
    return out;

fail_eat:
    free_prop_entries(entries, prop_count);
    free(et_c); free(vf_c); free(vt_c);
    return NULL;
}

static void free_c_string_array(char **arr, size_t count) {
    if (arr == NULL) return;
    for (size_t i = 0; i < count; i++) {
        free(arr[i]);
    }
    free(arr);
}

static int build_c_string_array(
        JNIEnv *env, jobjectArray jarr, char ***out_arr, size_t *out_count) {
    *out_arr = NULL;
    *out_count = 0;
    jsize n = jarr ? (*env)->GetArrayLength(env, jarr) : 0;
    if (n == 0) return 1;

    char **arr = (char **)calloc((size_t)n, sizeof(char *));
    if (arr == NULL) {
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return 0;
    }
    for (jsize i = 0; i < n; i++) {
        jstring js = (jstring)(*env)->GetObjectArrayElement(env, jarr, i);
        if ((*env)->ExceptionCheck(env)) {
            if (js) (*env)->DeleteLocalRef(env, js);
            free_c_string_array(arr, (size_t)i);
            return 0;
        }
        if (js == NULL) {
            free_c_string_array(arr, (size_t)i);
            throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
            return 0;
        }
        size_t dummy = 0;
        arr[i] = jstring_to_utf8(env, js, &dummy);
        (*env)->DeleteLocalRef(env, js);
        if ((*env)->ExceptionCheck(env) || arr[i] == NULL) {
            free_c_string_array(arr, (size_t)(i + 1));
            return 0;
        }
    }
    *out_arr = arr;
    *out_count = (size_t)n;
    return 1;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_forgetClosure(
        JNIEnv *env, jclass cls, jlong txn_handle, jlongArray root_ids,
        jint mode, jobjectArray child_edge_types, jboolean use_custom_child,
        jobjectArray provenance_edge_types, jboolean use_custom_prov,
        jstring preserve_property, jobjectArray remove_labels,
        jboolean has_timestamp_ms, jlong timestamp_ms) {
    init_cache(env); (void)cls;
    char **child_c = NULL, **prov_c = NULL, **rem_c = NULL;
    size_t child_count = 0, prov_count = 0, rem_count = 0;
    char *pp_c = NULL;
    lattice_node_id *roots_c = NULL;

    if (!build_c_string_array(env, child_edge_types, &child_c, &child_count)) goto fail_fc;
    if (!build_c_string_array(env, provenance_edge_types, &prov_c, &prov_count)) goto fail_fc;
    if (!build_c_string_array(env, remove_labels, &rem_c, &rem_count)) goto fail_fc;

    if (preserve_property != NULL) {
        size_t dummy = 0;
        pp_c = jstring_to_utf8(env, preserve_property, &dummy);
        if ((*env)->ExceptionCheck(env)) goto fail_fc;
    }

    jsize r_count = root_ids ? (*env)->GetArrayLength(env, root_ids) : 0;
    if (r_count > 0) {
        roots_c = (lattice_node_id *)malloc(sizeof(lattice_node_id) * (size_t)r_count);
        jlong *tmp = (jlong *)malloc(sizeof(jlong) * (size_t)r_count);
        if (!roots_c || !tmp) {
            free(tmp);
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            goto fail_fc;
        }
        (*env)->GetLongArrayRegion(env, root_ids, 0, r_count, tmp);
        for (jsize i = 0; i < r_count; i++) roots_c[i] = (lattice_node_id)tmp[i];
        free(tmp);
    }

    lattice_forget_closure_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(lattice_forget_closure_options);
    opts.mode = (lattice_forget_mode)mode;
    opts.child_edge_types = (const char *const *)child_c;
    opts.child_edge_type_count = child_count;
    opts.use_custom_child_edge_types = use_custom_child ? true : false;
    opts.provenance_edge_types = (const char *const *)prov_c;
    opts.provenance_edge_type_count = prov_count;
    opts.use_custom_provenance_edge_types = use_custom_prov ? true : false;
    opts.preserve_property = pp_c;
    opts.remove_labels = (const char *const *)rem_c;
    opts.remove_label_count = rem_count;
    opts.has_timestamp_ms = has_timestamp_ms ? true : false;
    opts.timestamp_ms = (int64_t)timestamp_ms;

    uint32_t roots_processed = 0;
    uint32_t derived_affected = 0;
    lattice_error rc = lattice_forget_closure(
        (lattice_txn *)(uintptr_t)txn_handle,
        roots_c, (size_t)r_count, &opts, &roots_processed, &derived_affected);

    free(roots_c);
    free(pp_c);
    free_c_string_array(child_c, child_count);
    free_c_string_array(prov_c, prov_count);
    free_c_string_array(rem_c, rem_count);
    if (!check(env, rc)) return NULL;

    jlong vals[2] = { (jlong)roots_processed, (jlong)derived_affected };
    jlongArray out = (*env)->NewLongArray(env, 2);
    if (out != NULL) {
        (*env)->SetLongArrayRegion(env, out, 0, 2, vals);
    }
    return out;

fail_fc:
    free(roots_c);
    free(pp_c);
    free_c_string_array(child_c, child_count);
    free_c_string_array(prov_c, prov_count);
    free_c_string_array(rem_c, rem_count);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* 4-Tier Native Entity Resolution                                     */
/* ------------------------------------------------------------------ */

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_resolveEntity(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jstring label, jstring name,
        jstring name_prop, jstring aliases_prop, jstring vector_prop,
        jfloatArray query_vec, jint max_edit_distance, jfloat max_vector_distance,
        jboolean disable_fuzzy, jboolean use_hash_embed,
        jboolean create_if_missing, jboolean record_alias) {
    init_cache(env); (void)cls;
    size_t name_len = 0, dummy = 0;
    char *lbl_c = NULL, *nm_c = NULL, *np_c = NULL, *ap_c = NULL, *vp_c = NULL;
    float *vec_c = NULL;

    lbl_c = label ? jstring_to_utf8(env, label, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_re;
    nm_c = name ? jstring_to_utf8(env, name, &name_len) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_re;
    np_c = name_prop ? jstring_to_utf8(env, name_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_re;
    ap_c = aliases_prop ? jstring_to_utf8(env, aliases_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_re;
    vp_c = vector_prop ? jstring_to_utf8(env, vector_prop, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) goto fail_re;

    jsize v_dims = query_vec ? (*env)->GetArrayLength(env, query_vec) : 0;
    if (v_dims > 0) {
        vec_c = (float *)malloc(sizeof(float) * (size_t)v_dims);
        if (vec_c == NULL) {
            throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
            goto fail_re;
        }
        (*env)->GetFloatArrayRegion(env, query_vec, 0, v_dims, vec_c);
    }

    lattice_resolve_entity_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(lattice_resolve_entity_options);
    opts.label = lbl_c;
    opts.name = nm_c;
    opts.name_len = name_len;
    opts.name_property = np_c;
    opts.aliases_property = ap_c;
    opts.vector_property = vp_c;
    opts.query_vector = vec_c;
    opts.query_vector_dims = (uint32_t)v_dims;
    opts.max_edit_distance = max_edit_distance > 0 ? (uint32_t)max_edit_distance : 0;
    opts.max_vector_distance = (float)max_vector_distance;
    opts.disable_fuzzy = disable_fuzzy ? true : false;
    opts.use_hash_embed = use_hash_embed ? true : false;
    opts.create_if_missing = create_if_missing ? true : false;
    opts.record_alias = record_alias ? true : false;

    lattice_resolve_entity_result res;
    memset(&res, 0, sizeof(res));
    lattice_error rc = lattice_resolve_entity(
        (lattice_txn *)(uintptr_t)txn_handle, &opts, &res);

    free(vec_c);
    free(lbl_c); free(nm_c); free(np_c); free(ap_c); free(vp_c);
    if (!check(env, rc)) return NULL;

    jobject j_found = (*env)->NewObject(env, CLS_BOOL, MID_BOOL_INIT, res.found ? JNI_TRUE : JNI_FALSE);
    jobject j_created = (*env)->NewObject(env, CLS_BOOL, MID_BOOL_INIT, res.created ? JNI_TRUE : JNI_FALSE);
    jobject j_nid = (*env)->NewObject(env, CLS_LONG, MID_LONG_INIT, (jlong)res.node_id);
    jobject j_kind = (*env)->NewObject(env, CLS_INTEGER, MID_INT_INIT, (jint)res.match_kind);
    jobject j_conf = (*env)->NewObject(env, CLS_DOUBLE, MID_DOUBLE_INIT, (jdouble)res.confidence);

    jobjectArray out = (*env)->NewObjectArray(env, 5, CLS_OBJECT, NULL);
    if (out != NULL) {
        (*env)->SetObjectArrayElement(env, out, 0, j_found);
        (*env)->SetObjectArrayElement(env, out, 1, j_created);
        (*env)->SetObjectArrayElement(env, out, 2, j_nid);
        (*env)->SetObjectArrayElement(env, out, 3, j_kind);
        (*env)->SetObjectArrayElement(env, out, 4, j_conf);
    }
    return out;

fail_re:
    free(vec_c);
    free(lbl_c); free(nm_c); free(np_c); free(ap_c); free(vp_c);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* Incremental Directory / Codebase / Markdown Vault Graph Indexer     */
/* ------------------------------------------------------------------ */

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_indexDirectory(
        JNIEnv *env, jclass cls, jlong db_handle, jstring dir_path,
        jlong max_file_bytes, jlong chunk_max_chars,
        jstring embed_model, jint hash_embed_dims,
        jboolean disable_prune_deleted, jboolean disable_gitignore,
        jboolean use_hash_embed, jboolean use_local_embed) {
    init_cache(env); (void)cls;
    size_t dummy = 0;
    char *dir_c = dir_path ? jstring_to_utf8(env, dir_path, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(dir_c); return NULL; }
    char *em_c = embed_model ? jstring_to_utf8(env, embed_model, &dummy) : NULL;
    if ((*env)->ExceptionCheck(env)) { free(dir_c); free(em_c); return NULL; }

    lattice_index_options opts;
    memset(&opts, 0, sizeof(opts));
    opts.struct_size = sizeof(lattice_index_options);
    opts.max_file_bytes = max_file_bytes > 0 ? (size_t)max_file_bytes : 0;
    opts.chunk_max_chars = chunk_max_chars > 0 ? (size_t)chunk_max_chars : 0;
    opts.embed_model = em_c;
    opts.hash_embed_dims = hash_embed_dims > 0 ? (uint16_t)hash_embed_dims : 0;
    opts.disable_prune_deleted = disable_prune_deleted ? true : false;
    opts.disable_gitignore = disable_gitignore ? true : false;
    opts.use_hash_embed = use_hash_embed ? true : false;
    opts.use_local_embed = use_local_embed ? true : false;

    lattice_index_stats stats;
    memset(&stats, 0, sizeof(stats));
    lattice_error rc = lattice_index_directory(
        (lattice_database *)(uintptr_t)db_handle, dir_c, &opts, &stats);
    free(dir_c);
    free(em_c);
    if (!check(env, rc)) return NULL;

    jlong vals[11] = {
        (jlong)stats.files_scanned,
        (jlong)stats.files_added,
        (jlong)stats.files_updated,
        (jlong)stats.files_unchanged,
        (jlong)stats.files_deleted,
        (jlong)stats.files_skipped,
        (jlong)stats.sections_created,
        (jlong)stats.symbols_created,
        (jlong)stats.links_created,
        (jlong)stats.embeddings_computed,
        (jlong)stats.duration_ns
    };
    jlongArray out = (*env)->NewLongArray(env, 11);
    if (out != NULL) {
        (*env)->SetLongArrayRegion(env, out, 0, 11, vals);
    }
    return out;
}

/* ------------------------------------------------------------------ */
/* Hierarchical Leiden Communities & Snapshot Deltas (LSM1 / LSD1)     */
/* ------------------------------------------------------------------ */

static jbyteArray owned_bytes_to_jbytearray(JNIEnv *env, uint8_t *bytes, size_t len) {
    if (len > INT32_MAX) {
        if (bytes != NULL) lattice_free_bytes(bytes, len);
        throw_lattice(env, LATTICE_ERROR_VALUE_TOO_LARGE);
        return NULL;
    }
    jbyteArray out = (*env)->NewByteArray(env, (jsize)len);
    if (out == NULL) {
        if (bytes != NULL) lattice_free_bytes(bytes, len);
        return NULL;
    }
    if (len > 0 && bytes != NULL) {
        (*env)->SetByteArrayRegion(env, out, 0, (jsize)len, (const jbyte *)bytes);
    }
    if (bytes != NULL) {
        lattice_free_bytes(bytes, len);
    }
    return out;
}

static int copy_jbytearray_optional(JNIEnv *env, jbyteArray arr, uint8_t **buf_out, size_t *len_out) {
    *buf_out = NULL;
    *len_out = 0;
    if (arr == NULL) {
        return 1;
    }
    jsize len = (*env)->GetArrayLength(env, arr);
    if (len <= 0) {
        return 1;
    }
    uint8_t *buf = (uint8_t *)malloc((size_t)len);
    if (buf == NULL) {
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return 0;
    }
    (*env)->GetByteArrayRegion(env, arr, 0, len, (jbyte *)buf);
    if ((*env)->ExceptionCheck(env)) {
        free(buf);
        return 0;
    }
    *buf_out = buf;
    *len_out = (size_t)len;
    return 1;
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_refreshHierarchy(
        JNIEnv *env, jclass cls, jlong db_handle,
        jboolean has_options, jint levels,
        jdouble base_resolution, jdouble resolution_scale,
        jstring label, jstring relationship_type,
        jint summary_max_entities, jboolean disable_incremental) {
    init_cache(env); (void)cls;
    char *lbl_c = NULL;
    char *rel_c = NULL;
    lattice_hierarchy_options opts;
    const lattice_hierarchy_options *opts_ptr = NULL;

    if (has_options == JNI_TRUE) {
        if (levels < 0 || levels > 255 || summary_max_entities < 0) {
            throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
            return NULL;
        }
        size_t dummy = 0;
        lbl_c = label ? jstring_to_utf8(env, label, &dummy) : NULL;
        if ((*env)->ExceptionCheck(env)) { free(lbl_c); return NULL; }
        rel_c = relationship_type ? jstring_to_utf8(env, relationship_type, &dummy) : NULL;
        if ((*env)->ExceptionCheck(env)) { free(lbl_c); free(rel_c); return NULL; }

        memset(&opts, 0, sizeof(opts));
        opts.struct_size = sizeof(lattice_hierarchy_options);
        opts.levels = (uint8_t)levels;
        opts.base_resolution = (double)base_resolution;
        opts.resolution_scale = (double)resolution_scale;
        opts.label = lbl_c;
        opts.relationship_type = rel_c;
        opts.summary_max_entities = (uint32_t)summary_max_entities;
        opts.disable_incremental = disable_incremental == JNI_TRUE;
        opts_ptr = &opts;
    }

    lattice_hierarchy_stats stats;
    memset(&stats, 0, sizeof(stats));
    lattice_error rc = lattice_refresh_hierarchy(
        (lattice_database *)(uintptr_t)db_handle, opts_ptr, &stats);
    free(lbl_c);
    free(rel_c);
    if (!check(env, rc)) return NULL;

    jlong counts[5] = {
        (jlong)stats.levels_built,
        (jlong)stats.communities_created,
        (jlong)stats.communities_updated,
        (jlong)stats.communities_unchanged,
        (jlong)stats.communities_removed
    };
    jlongArray j_counts = (*env)->NewLongArray(env, 5);
    if (j_counts == NULL) return NULL;
    (*env)->SetLongArrayRegion(env, j_counts, 0, 5, counts);

    jobject j_mod = (*env)->NewObject(env, CLS_DOUBLE, MID_DOUBLE_INIT, (jdouble)stats.modularity);
    if (j_mod == NULL) return NULL;

    jobjectArray out = (*env)->NewObjectArray(env, 2, CLS_OBJECT, NULL);
    if (out != NULL) {
        (*env)->SetObjectArrayElement(env, out, 0, j_counts);
        (*env)->SetObjectArrayElement(env, out, 1, j_mod);
    }
    return out;
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_setCommunitySummary(
        JNIEnv *env, jclass cls, jlong db_handle,
        jlong community_node_id, jstring summary) {
    init_cache(env); (void)cls;
    if (summary == NULL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return;
    }
    size_t sum_len = 0;
    char *sum_c = jstring_to_utf8(env, summary, &sum_len);
    if ((*env)->ExceptionCheck(env)) { free(sum_c); return; }

    lattice_error rc = lattice_set_community_summary(
        (lattice_database *)(uintptr_t)db_handle,
        (lattice_node_id)community_node_id,
        sum_c ? sum_c : "",
        sum_len);
    free(sum_c);
    check(env, rc);
}

JNIEXPORT void JNICALL
Java_io_latticedb_Native_setCommunitySummaryTxn(
        JNIEnv *env, jclass cls, jlong txn_handle,
        jlong community_node_id, jstring summary) {
    init_cache(env); (void)cls;
    if (summary == NULL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return;
    }
    size_t sum_len = 0;
    char *sum_c = jstring_to_utf8(env, summary, &sum_len);
    if ((*env)->ExceptionCheck(env)) { free(sum_c); return; }

    lattice_error rc = lattice_set_community_summary_txn(
        (lattice_txn *)(uintptr_t)txn_handle,
        (lattice_node_id)community_node_id,
        sum_c ? sum_c : "",
        sum_len);
    free(sum_c);
    check(env, rc);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_databaseSnapshotManifest(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    uint8_t *bytes = NULL;
    size_t len = 0;
    lattice_error rc = lattice_database_snapshot_manifest(
        (lattice_database *)(uintptr_t)db_handle, &bytes, &len);
    if (!check(env, rc)) return NULL;
    return owned_bytes_to_jbytearray(env, bytes, len);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_databaseSnapshotDiff(
        JNIEnv *env, jclass cls, jlong db_handle, jbyteArray base_manifest) {
    init_cache(env); (void)cls;
    uint8_t *base_c = NULL;
    size_t base_len = 0;
    if (!copy_jbytearray_optional(env, base_manifest, &base_c, &base_len)) {
        return NULL;
    }
    uint8_t *delta_c = NULL;
    size_t delta_len = 0;
    lattice_error rc = lattice_database_snapshot_diff(
        (lattice_database *)(uintptr_t)db_handle,
        base_c,
        base_len,
        &delta_c,
        &delta_len);
    free(base_c);
    if (!check(env, rc)) return NULL;
    return owned_bytes_to_jbytearray(env, delta_c, delta_len);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_snapshotManifestBytes(JNIEnv *env, jclass cls, jbyteArray db_bytes) {
    init_cache(env); (void)cls;
    uint8_t *db_c = NULL;
    size_t db_len = 0;
    if (!copy_jbytearray_optional(env, db_bytes, &db_c, &db_len)) {
        return NULL;
    }
    uint8_t *manifest_c = NULL;
    size_t manifest_len = 0;
    lattice_error rc = lattice_snapshot_manifest_bytes(
        db_c, db_len, &manifest_c, &manifest_len);
    free(db_c);
    if (!check(env, rc)) return NULL;
    return owned_bytes_to_jbytearray(env, manifest_c, manifest_len);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_snapshotDiffBytes(
        JNIEnv *env, jclass cls, jbyteArray target_bytes, jbyteArray base_manifest) {
    init_cache(env); (void)cls;
    uint8_t *target_c = NULL;
    size_t target_len = 0;
    if (!copy_jbytearray_optional(env, target_bytes, &target_c, &target_len)) {
        return NULL;
    }
    uint8_t *base_c = NULL;
    size_t base_len = 0;
    if (!copy_jbytearray_optional(env, base_manifest, &base_c, &base_len)) {
        free(target_c);
        return NULL;
    }
    uint8_t *delta_c = NULL;
    size_t delta_len = 0;
    lattice_error rc = lattice_snapshot_diff_bytes(
        base_c,
        base_len,
        target_c,
        target_len,
        &delta_c,
        &delta_len);
    free(base_c);
    free(target_c);
    if (!check(env, rc)) return NULL;
    return owned_bytes_to_jbytearray(env, delta_c, delta_len);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_snapshotApplyBytes(
        JNIEnv *env, jclass cls, jbyteArray base_bytes, jbyteArray delta_bytes) {
    init_cache(env); (void)cls;
    uint8_t *base_c = NULL;
    size_t base_len = 0;
    if (!copy_jbytearray_optional(env, base_bytes, &base_c, &base_len)) {
        return NULL;
    }
    uint8_t *delta_c = NULL;
    size_t delta_len = 0;
    if (!copy_jbytearray_optional(env, delta_bytes, &delta_c, &delta_len)) {
        free(base_c);
        return NULL;
    }
    uint8_t *target_c = NULL;
    size_t target_len = 0;
    lattice_error rc = lattice_snapshot_apply_bytes(
        base_c,
        base_len,
        delta_c,
        delta_len,
        &target_c,
        &target_len);
    free(base_c);
    free(delta_c);
    if (!check(env, rc)) return NULL;
    return owned_bytes_to_jbytearray(env, target_c, target_len);
}

JNIEXPORT jobjectArray JNICALL
Java_io_latticedb_Native_snapshotInspectDelta(JNIEnv *env, jclass cls, jbyteArray delta_bytes) {
    init_cache(env); (void)cls;
    uint8_t *delta_c = NULL;
    size_t delta_len = 0;
    if (!copy_jbytearray_optional(env, delta_bytes, &delta_c, &delta_len)) {
        return NULL;
    }
    lattice_snapshot_delta_info info;
    memset(&info, 0, sizeof(info));
    lattice_error rc = lattice_snapshot_inspect_delta(delta_c, delta_len, &info);
    free(delta_c);
    if (!check(env, rc)) return NULL;

    jlong fields[12] = {
        info.is_encrypted ? 1 : 0,
        info.is_bootstrap ? 1 : 0,
        (jlong)info.header_size,
        (jlong)info.block_size,
        (jlong)info.base_blocks,
        (jlong)info.target_blocks,
        (jlong)info.changed_blocks,
        (jlong)info.unchanged_blocks,
        (jlong)info.delta_bytes,
        (jlong)info.target_file_bytes,
        (jlong)(uint64_t)info.expected_target_crc32c,
        (jlong)(uint64_t)info.delta_crc32c
    };
    jlongArray j_fields = (*env)->NewLongArray(env, 12);
    if (j_fields == NULL) return NULL;
    (*env)->SetLongArrayRegion(env, j_fields, 0, 12, fields);

    jbyteArray j_dbid = (*env)->NewByteArray(env, 16);
    if (j_dbid == NULL) return NULL;
    (*env)->SetByteArrayRegion(env, j_dbid, 0, 16, (const jbyte *)info.db_id);

    jobject j_savings = (*env)->NewObject(env, CLS_DOUBLE, MID_DOUBLE_INIT, (jdouble)info.savings_ratio);
    if (j_savings == NULL) return NULL;

    jobjectArray out = (*env)->NewObjectArray(env, 3, CLS_OBJECT, NULL);
    if (out != NULL) {
        (*env)->SetObjectArrayElement(env, out, 0, j_fields);
        (*env)->SetObjectArrayElement(env, out, 1, j_dbid);
        (*env)->SetObjectArrayElement(env, out, 2, j_savings);
    }
    return out;
}

/* ------------------------------------------------------------------ */
/* Content-addressed immutable blobs and zero-copy spans               */
/* ------------------------------------------------------------------ */

JNIEXPORT jobject JNICALL
Java_io_latticedb_Native_blobPut(JNIEnv *env, jclass cls, jlong txn_handle,
                                 jbyteArray data, jboolean is_text) {
    init_cache(env); (void)cls;
    if (data == NULL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    uint8_t *buf = NULL;
    size_t len = 0;
    if (!copy_jbytearray_optional(env, data, &buf, &len)) {
        return NULL;
    }
    lattice_span span;
    memset(&span, 0, sizeof(span));
    lattice_error rc = lattice_blob_put(
        (lattice_txn *)(uintptr_t)txn_handle,
        buf ? buf : (const uint8_t *)"",
        len,
        is_text == JNI_TRUE,
        &span);
    free(buf);
    if (!check(env, rc)) return NULL;
    return (*env)->NewObject(env, CLS_SPAN, MID_SPAN_INIT,
        (jlong)span.blob_id,
        (jlong)(uint64_t)span.offset,
        (jlong)(uint64_t)span.length);
}

JNIEXPORT jbyteArray JNICALL
Java_io_latticedb_Native_spanRead(JNIEnv *env, jclass cls, jlong db_handle, jlong txn_handle,
                                  jlong blob_id, jlong offset, jlong length,
                                  jlong slice_offset, jlong max_len) {
    init_cache(env); (void)cls;
    if (offset < 0 || offset > 0xFFFFFFFFLL ||
        length < 0 || length > 0xFFFFFFFFLL ||
        slice_offset < 0 || slice_offset > 0xFFFFFFFFLL) {
        throw_lattice(env, LATTICE_ERROR_INVALID_ARG);
        return NULL;
    }
    lattice_span span;
    span.blob_id = (uint64_t)blob_id;
    span.offset = (uint32_t)offset;
    span.length = (uint32_t)length;

    uint32_t u_slice_off = (uint32_t)slice_offset;
    uint32_t remaining = u_slice_off <= span.length ? (span.length - u_slice_off) : 0;
    uint32_t req_max = max_len < 0
        ? remaining
        : (max_len > 0xFFFFFFFFLL ? 0xFFFFFFFFU : (uint32_t)max_len);
    size_t alloc_len = req_max < remaining ? (size_t)req_max : (size_t)remaining;
    if (alloc_len > (size_t)0x7FFFFFFF) {
        throw_lattice(env, LATTICE_ERROR_VALUE_TOO_LARGE);
        return NULL;
    }

    uint8_t dummy = 0;
    uint8_t *buf = alloc_len > 0 ? (uint8_t *)malloc(alloc_len) : &dummy;
    if (buf == NULL) {
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return NULL;
    }

    size_t bytes_read = 0;
    lattice_error rc = lattice_span_read(
        (lattice_database *)(uintptr_t)db_handle,
        txn_handle != 0 ? (lattice_txn *)(uintptr_t)txn_handle : NULL,
        span,
        u_slice_off,
        req_max,
        buf,
        &bytes_read,
        NULL);
    if (!check(env, rc)) {
        if (alloc_len > 0) free(buf);
        return NULL;
    }
    jbyteArray out = (*env)->NewByteArray(env, (jsize)bytes_read);
    if (out != NULL && bytes_read > 0) {
        (*env)->SetByteArrayRegion(env, out, 0, (jsize)bytes_read, (const jbyte *)buf);
    }
    if (alloc_len > 0) free(buf);
    return out;
}

JNIEXPORT jlongArray JNICALL
Java_io_latticedb_Native_blobsGc(JNIEnv *env, jclass cls, jlong db_handle) {
    init_cache(env); (void)cls;
    uint64_t compacted = 0;
    uint64_t reclaimed = 0;
    lattice_error rc = lattice_blobs_gc(
        (lattice_database *)(uintptr_t)db_handle,
        &compacted,
        &reclaimed);
    if (!check(env, rc)) return NULL;
    jlong vals[2] = { (jlong)compacted, (jlong)reclaimed };
    jlongArray out = (*env)->NewLongArray(env, 2);
    if (out == NULL) return NULL;
    (*env)->SetLongArrayRegion(env, out, 0, 2, vals);
    return out;
}

/* ------------------------------------------------------------------ */
/* Embedded CLI Runner                                                 */
/* ------------------------------------------------------------------ */

JNIEXPORT jint JNICALL
Java_io_latticedb_Native_cliRun(JNIEnv *env, jclass cls, jobjectArray argv) {
    init_cache(env); (void)cls;
    jsize n = argv ? (*env)->GetArrayLength(env, argv) : 0;
    if (n == 0) {
        const char *default_argv[1] = { "lattice" };
        return (jint)lattice_cli_run(1, default_argv);
    }

    char **c_argv = (char **)calloc((size_t)n, sizeof(char *));
    if (c_argv == NULL) {
        throw_lattice(env, LATTICE_ERROR_OUT_OF_MEMORY);
        return 1;
    }

    for (jsize i = 0; i < n; i++) {
        jstring js = (jstring)(*env)->GetObjectArrayElement(env, argv, i);
        size_t dummy = 0;
        if (js != NULL) {
            c_argv[i] = jstring_to_utf8(env, js, &dummy);
            (*env)->DeleteLocalRef(env, js);
            if ((*env)->ExceptionCheck(env)) {
                for (jsize k = 0; k <= i; k++) free(c_argv[k]);
                free(c_argv);
                return 1;
            }
        } else {
            c_argv[i] = (char *)calloc(1, 1);
        }
    }

    int rc = lattice_cli_run((int)n, (const char *const *)c_argv);
    for (jsize i = 0; i < n; i++) free(c_argv[i]);
    free(c_argv);
    return (jint)rc;
}
