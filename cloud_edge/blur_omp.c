#include <omp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char** argv) {
    if (argc < 3) { fprintf(stderr, "Usage: %s image.raw threads\n", argv[0]); return 1; }
    const int W = 4096, H = 4096;
    const size_t N = (size_t)W * H;
    int threads = atoi(argv[2]);
    omp_set_num_threads(threads);

    uint8_t* in = (uint8_t*)malloc(N);
    uint8_t* out = (uint8_t*)malloc(N);
    FILE* f = fopen(argv[1], "rb");
    if (!f || fread(in, 1, N, f) != N) { perror("read"); return 1; }
    fclose(f);

    double t0 = omp_get_wtime();
    #pragma omp parallel for schedule(static)
    for (int y = 0; y < H; ++y) {
        for (int x = 0; x < W; ++x) {
            int sum = 0;
            for (int dy = -2; dy <= 2; ++dy) {
                int yy = y + dy; if (yy < 0) yy = 0; if (yy >= H) yy = H - 1;
                for (int dx = -2; dx <= 2; ++dx) {
                    int xx = x + dx; if (xx < 0) xx = 0; if (xx >= W) xx = W - 1;
                    sum += in[yy * W + xx];
                }
            }
            out[y * W + x] = (uint8_t)(sum / 25);
        }
    }
    double dt = omp_get_wtime() - t0;

    unsigned long long csum = 0;
    for (size_t i = 0; i < N; ++i) csum += out[i];
    printf("threads=%d elapsed_s=%.6f checksum=%llu\n", threads, dt, csum);

    free(in); free(out);
    return 0;
}