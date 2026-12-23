// x87.c : what a processor's own 80-bit instructions answer, over special and
// ordinary values, to compare a translator with. Which NaN it is doesn't
// matter.
#include <math.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
typedef long double L;
static void say(const char *n, L a, L b, L r) { if (r != r) printf("%s(%La, %La) = nan\n", n, a, b); else printf("%s(%La, %La) = %.20Lg\n", n, a, b, r); }
#define ONE(n, i) static L n(L a, L b) { (void)b; __asm__(i : "+t"(a)); return a; }
#define TWO(n, i) static L n(L a, L b) { __asm__(i : "+t"(a) : "u"(b)); return a; }
#define POP(n, i) static L n(L a, L b) { __asm__(i : "+t"(a) : "u"(b) : "st(1)"); return a; }
ONE(fsqrt_, "fsqrt") ONE(frndint_, "frndint") ONE(fsin_, "fsin") ONE(fcos_, "fcos") ONE(f2xm1_, "f2xm1") ONE(fabs_, "fabs") ONE(fchs_, "fchs")
// These two may stop halfway, and say so: a program goes on until they are done.
#define REM(n, i) static L n(L a, L b) { __asm__("1: " i "; fnstsw %%ax; testb $4, %%ah; jnz 1b" : "+t"(a) : "u"(b) : "ax", "cc"); return a; }
REM(fprem_, "fprem") REM(fprem1_, "fprem1")
TWO(fscale_, "fscale") POP(fyl2x_, "fyl2x") POP(fyl2xp1_, "fyl2xp1") POP(fpatan_, "fpatan")
static L add_(L a, L b) { return a + b; } static L mul_(L a, L b) { return a * b; } static L div_(L a, L b) { return a / b; }
static struct { const char *n; L (*f)(L, L); int two; } ops[] = {{"fsqrt", fsqrt_, 0}, {"frndint", frndint_, 0}, {"fsin", fsin_, 0}, {"fcos", fcos_, 0}, {"f2xm1", f2xm1_, 0},
  {"fabs", fabs_, 0}, {"fchs", fchs_, 0}, {"fprem", fprem_, 1}, {"fprem1", fprem1_, 1}, {"fscale", fscale_, 1}, {"fyl2x", fyl2x_, 1}, {"fyl2xp1", fyl2xp1_, 1}, {"fpatan", fpatan_, 1},
  {"add", add_, 1}, {"mul", mul_, 1}, {"div", div_, 1}};
int main(void) {
  L v[] = {0.0L, -0.0L, 1.0L, -1.0L, 0.5L, -0.5L, 2.0L, 3.0L, -3.0L, 0.1L, -0.1L, 0.25L, 1e-30L, -1e-30L, 1e30L, 7.5L, 1e4000L, -1e4000L, 1e-4000L, 3.6e-4951L, INFINITY, -INFINITY, NAN};
  int n = sizeof v / sizeof *v;
  for (unsigned o = 0; o < sizeof ops / sizeof *ops; o++) {
    int expm = !strcmp(ops[o].n, "f2xm1"), logp = !strcmp(ops[o].n, "fyl2xp1");
    uint64_t x = 88172645463325252u;
    for (int i = 0; i < n; i++)
      for (int j = 0; j < (ops[o].two ? n : 1); j++)
        if (!(expm && !(fabsl(v[i]) <= 1)) && !(logp && !(fabsl(v[i]) <= 0.25L))) // undefined there
          say(ops[o].n, v[i], v[j], ops[o].f(v[i], v[j]));
    for (int i = 0; i < 1000; i++) {
      L w[2];
      for (int k = 0; k < 2; k++) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; w[k] = ((L)(x >> 11) / (1ull << 53)) * (k ? 20 : 1); }
      if (logp) w[0] = w[0] / 4 * (i % 2 ? 1 : 1e-6L);
      say(ops[o].n, w[0], w[1], ops[o].f(w[0], w[1]));
    }
  }
}
