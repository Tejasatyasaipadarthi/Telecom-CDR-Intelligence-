# Deploy the dashboard on Render

The repository includes a Render Blueprint in `render.yaml`. The dashboard uses
the tracked cleaned dataset and does not require the Spark or Kafka components
to run.

1. Sign in to [Render](https://render.com/) with the GitHub account that can
   access this repository.
2. Select **New +** > **Blueprint** and connect
   `Tejasatyasaipadarthi/Telecom-CDR-Intelligence-`.
3. Select the `main` branch and approve the `telecom-cdr-dashboard` web service
   described by `render.yaml`.
4. Wait for the first build to finish, then open its `onrender.com` URL.

The service uses the free plan, so it may take a little time to wake after
inactivity. The deployed URL is accessible to anyone who has it. The bundled
dataset is synthetic and privacy-safe; do not deploy real subscriber records
without reviewing access and privacy requirements.
