
module.exports = {
  apps: [
    {
      name: 'minio-kafka-worker',
      script: './src/worker.js',
      cwd: '/var/www/scheduler-minio',
      instances: 1,
      exec_mode: 'fork',

      autorestart: true,
      watch: false,
      max_memory_restart: '500M',
      restart_delay: 5000,
      exp_backoff_restart_delay: 100,

      time: true,
      merge_logs: true,
      log_date_format: 'YYYY-MM-DD HH:mm:ss Z',

      out_file: './logs/worker-out.log',
      error_file: './logs/worker-error.log',

      env: {
        NODE_ENV: 'production',
      },
    },
  ],
};
