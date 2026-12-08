import { z } from 'zod'

export const queuePolicySchema = z
  .object({
    business: z.number().min(0).max(100).multipleOf(0.01),
    length: z.number().min(0).max(100).multipleOf(0.01),
    seconds: z.number().int().min(1).max(86400),
    scores: z.array(z.number().int().min(0).max(100)).length(10),
    reason: z.string().trim().min(1).max(500),
  })
  .refine(
    (v) => Math.round(v.business * 100) + Math.round(v.length * 100) === 10000,
    {
      path: ['length'],
      message: 'Weights must total 100%.',
    }
  )
  .refine((v) => v.scores.every((n, i) => i === 0 || n <= v.scores[i - 1]), {
    path: ['scores'],
    message: 'Length scores must be nonincreasing.',
  })

export type QueuePolicyValues = z.infer<typeof queuePolicySchema>

export const queueModelSchema = z.object({
  model_name: z
    .string()
    .min(1)
    .refine(
      (v) => new TextEncoder().encode(v).length <= 128 && !/[\s\p{Cc}]/u.test(v)
    ),
  enabled: z.boolean(),
  next_model: z
    .string()
    .refine(
      (v) => new TextEncoder().encode(v).length <= 128 && !/[\s\p{Cc}]/u.test(v)
    ),
  next_sensitive_model: z
    .string()
    .refine(
      (v) => new TextEncoder().encode(v).length <= 128 && !/[\s\p{Cc}]/u.test(v)
    ),
  max_concurrency_characters: z.number().int().min(0).max(2147483647),
  max_concurrency: z.number().int().min(1).max(10000),
  max_waiting: z.number().int().min(1).max(10000),
  max_waiting_per_key: z.number().int().min(1).max(10000),
  max_waiting_per_user: z.number().int().min(1).max(10000),
  max_wait_seconds: z.number().int().min(1).max(86400),
  reason: z
    .string()
    .trim()
    .min(1)
    .refine((v) => new TextEncoder().encode(v).length <= 500),
})
export type QueueModelValues = z.infer<typeof queueModelSchema>
