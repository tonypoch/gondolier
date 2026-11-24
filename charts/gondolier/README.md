# Gondolier Helm Chart

## 1. Description

This Helm chart deploys the Gondolier platform on a Kubernetes cluster.

The chart supports two deployment modes:
- **`distributed` mode**: Creates eleven separate `Deployment` and `Service` resources.
- **`monolith` mode**: Creates one `Deployment` that runs all services in one pod.

The chart includes three configuration profiles:
- [`values.yaml`](./values.yaml): Default parameters for standard clusters.
- [`values-dev.yaml`](./values-dev.yaml): Parameters for local KinD or k3d clusters.
- [`values-prod.yaml`](./values-prod.yaml): Parameters for high availability, autoscaling, Ingress, RBAC, and network policies.

Set `postgresql.enabled=true` to deploy an in-cluster PostgreSQL database for shared state and Doge crash recovery.

---

## 2. Procedures

### 2.1 Validate the Chart
1. Lint the chart templates and values:
   ```bash
   helm lint ./charts/gondolier
   ```

### 2.2 Install the Chart
1. Install Gondolier in the `gondolier` namespace:
   ```bash
   helm upgrade --install gondolier ./charts/gondolier \
     -n gondolier --create-namespace
   ```
2. Check the status of the pods:
   ```bash
   kubectl get pods -n gondolier
   ```
3. Run the Helm connection test:
   ```bash
   helm test gondolier -n gondolier
   ```

### 2.3 Uninstall the Chart
1. Remove the Helm release from the cluster:
   ```bash
   helm uninstall gondolier -n gondolier
   ```
