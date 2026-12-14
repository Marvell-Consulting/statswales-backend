// Reads the service's settings from the environment, all optional:
//   PORT       the port to listen on, 8080 by default
//   MODEL_DIR  the folder holding the model files, /app/model by default (where the Docker image puts them)
//   THREADS    the processor threads the model uses for each embedding, 1 by default
const whole = (env, name, fallback, max) => {
  const value = env[name] ?? String(fallback);
  const n = Number(value);
  if (!/^\d+$/.test(value) || n < 1 || n > max) throw new Error(`${name} must be a whole number from 1 to ${max}`);
  return n;
};

export const readSettings = (env) => ({
  port: whole(env, 'PORT', 8080, 65535),
  modelDir: env.MODEL_DIR ?? '/app/model',
  threads: whole(env, 'THREADS', 1, 64)
});
