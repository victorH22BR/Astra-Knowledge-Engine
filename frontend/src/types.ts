export type ServiceState = {
  status: "up" | "down";
  detail?: string | null;
};

export type HealthState = {
  status: "ok" | "degraded";
  version: string;
  timestamp: string;
  services: {
    database: ServiceState;
    qdrant: ServiceState;
    ollama: ServiceState;
  };
};
