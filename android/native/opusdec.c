/*
 * libmirrortap_opusdec.so — Standalone OGG/Opus -> 16 kHz Mono PCM WAV decoder for Android (API 26+).
 * Ensures fast, OEM-independent voice note decoding on Android 8-16 without requiring ffmpeg.
 *
 * Usage: libmirrortap_opusdec.so <input.ogg> <output.wav>
 */

#include <opusfile.h>

#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define MAX_INPUT_BYTES (64u * 1024u * 1024u)
/* ~20 minutes at 16 kHz 16-bit mono (~38.4 MB) */
#define MAX_OUT_SAMPLES (16000u * 1200u)

static void write_le16(uint8_t *dst, uint16_t v) {
    dst[0] = (uint8_t)(v & 0xFFu);
    dst[1] = (uint8_t)((v >> 8) & 0xFFu);
}

static void write_le32(uint8_t *dst, uint32_t v) {
    dst[0] = (uint8_t)(v & 0xFFu);
    dst[1] = (uint8_t)((v >> 8) & 0xFFu);
    dst[2] = (uint8_t)((v >> 16) & 0xFFu);
    dst[3] = (uint8_t)((v >> 24) & 0xFFu);
}

static int write_wav_header(FILE *fp, uint32_t data_bytes) {
    uint8_t hdr[44];
    uint32_t sample_rate = 16000u;
    uint16_t channels = 1u;
    uint16_t bits = 16u;
    uint16_t block_align = (uint16_t)(channels * (bits / 8u));
    uint32_t byte_rate = sample_rate * (uint32_t)block_align;

    memcpy(hdr + 0, "RIFF", 4);
    write_le32(hdr + 4, 36u + data_bytes);
    memcpy(hdr + 8, "WAVE", 4);
    memcpy(hdr + 12, "fmt ", 4);
    write_le32(hdr + 16, 16u);
    write_le16(hdr + 20, 1u); /* PCM */
    write_le16(hdr + 22, channels);
    write_le32(hdr + 24, sample_rate);
    write_le32(hdr + 28, byte_rate);
    write_le16(hdr + 32, block_align);
    write_le16(hdr + 34, bits);
    memcpy(hdr + 36, "data", 4);
    write_le32(hdr + 40, data_bytes);
    return fwrite(hdr, 1, sizeof(hdr), fp) == sizeof(hdr) ? 0 : -1;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s <input.ogg> <output.wav>\n", argc > 0 ? argv[0] : "opusdec");
        return 1;
    }
    const char *in_path = argv[1];
    const char *out_path = argv[2];

    FILE *fin = fopen(in_path, "rb");
    if (!fin) {
        fprintf(stderr, "failed to open input\n");
        return 2;
    }
    if (fseek(fin, 0, SEEK_END) != 0) {
        fclose(fin);
        return 2;
    }
    long raw_sz = ftell(fin);
    if (raw_sz <= 16 || (unsigned long)raw_sz > MAX_INPUT_BYTES) {
        fclose(fin);
        fprintf(stderr, "invalid input size: %ld\n", raw_sz);
        return 2;
    }
    if (fseek(fin, 0, SEEK_SET) != 0) {
        fclose(fin);
        return 2;
    }

    unsigned char *raw_buf = (unsigned char *)malloc((size_t)raw_sz);
    if (!raw_buf) {
        fclose(fin);
        fprintf(stderr, "out of memory\n");
        return 3;
    }
    if (fread(raw_buf, 1, (size_t)raw_sz, fin) != (size_t)raw_sz) {
        free(raw_buf);
        fclose(fin);
        fprintf(stderr, "failed reading input\n");
        return 2;
    }
    fclose(fin);

    int op_err = 0;
    OggOpusFile *of = op_open_memory(raw_buf, (size_t)raw_sz, &op_err);
    if (!of) {
        free(raw_buf);
        fprintf(stderr, "invalid Ogg/Opus stream (err=%d)\n", op_err);
        return 4;
    }

    FILE *fout = fopen(out_path, "wb");
    if (!fout) {
        op_free(of);
        free(raw_buf);
        fprintf(stderr, "failed creating output wav\n");
        return 5;
    }
    if (write_wav_header(fout, 0u) != 0) {
        fclose(fout);
        op_free(of);
        free(raw_buf);
        return 5;
    }

    /* op_read_float_stereo outputs 48 kHz stereo; mix to mono and decimate 3:1 ([0.25, 0.50, 0.25]) -> 16 kHz */
    float stereo_chunk[5760 * 2];
    int16_t out_chunk[4096];
    size_t out_chunk_len = 0;
    uint32_t total_out_samples = 0;

    float tri[3] = {0.0f, 0.0f, 0.0f};
    int tri_idx = 0;

    for (;;) {
        int frames = op_read_float_stereo(of, stereo_chunk, (int)(sizeof(stereo_chunk) / sizeof(stereo_chunk[0])));
        if (frames == OP_HOLE) {
            continue;
        }
        if (frames <= 0) {
            break;
        }
        for (int i = 0; i < frames; ++i) {
            float mono = 0.5f * (stereo_chunk[i * 2] + stereo_chunk[i * 2 + 1]);
            tri[tri_idx++] = mono;
            if (tri_idx == 3) {
                tri_idx = 0;
                if (total_out_samples < MAX_OUT_SAMPLES) {
                    float filtered = 0.25f * tri[0] + 0.50f * tri[1] + 0.25f * tri[2];
                    float scaled = filtered * 32767.0f;
                    if (scaled > 32767.0f) scaled = 32767.0f;
                    if (scaled < -32768.0f) scaled = -32768.0f;
                    out_chunk[out_chunk_len++] = (int16_t)lrintf(scaled);
                    total_out_samples++;
                    if (out_chunk_len >= (sizeof(out_chunk) / sizeof(out_chunk[0]))) {
                        if (fwrite(out_chunk, sizeof(int16_t), out_chunk_len, fout) != out_chunk_len) {
                            fclose(fout);
                            op_free(of);
                            free(raw_buf);
                            return 6;
                        }
                        out_chunk_len = 0;
                    }
                }
            }
        }
        if (total_out_samples >= MAX_OUT_SAMPLES) {
            break;
        }
    }

    if (out_chunk_len > 0) {
        if (fwrite(out_chunk, sizeof(int16_t), out_chunk_len, fout) != out_chunk_len) {
            fclose(fout);
            op_free(of);
            free(raw_buf);
            return 6;
        }
    }

    uint32_t data_bytes = total_out_samples * (uint32_t)sizeof(int16_t);
    if (fseek(fout, 0, SEEK_SET) != 0 || write_wav_header(fout, data_bytes) != 0) {
        fclose(fout);
        op_free(of);
        free(raw_buf);
        return 6;
    }
    fclose(fout);
    op_free(of);
    free(raw_buf);

    if (data_bytes == 0) {
        fprintf(stderr, "no PCM samples decoded\n");
        return 7;
    }
    printf("pcm_bytes=%u\n", data_bytes);
    return 0;
}
