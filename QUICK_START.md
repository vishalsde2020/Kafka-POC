# Quick Start - Push to GitHub

## Step-by-Step Commands

```bash
# 1. Navigate to your local clone of the repository
cd /path/to/Kafka-POC

# 2. Copy the project files (adjust path as needed)
cp -r kafka-autoscale/* .

# 3. Check what's being added
git status

# 4. Stage all files
git add .

# 5. Commit with a message
git commit -m "Initial commit: Kafka consumer auto-scaling POC with local and OpenShift deployment"

# 6. Push to GitHub
git push origin main
# (or 'master' if that's your default branch)
```

## Verify on GitHub

Visit: https://github.com/vishalsde2020/Kafka-POC

You should see:
- ✅ All files uploaded
- ✅ README.md displayed on homepage
- ✅ Directory structure visible

## Quick Test Locally

```bash
# Start the stack
docker-compose up -d

# Check services
docker-compose ps

# Generate test load
docker-compose exec producer python producer.py --rate 1000 --duration 60

# Watch auto-scaling
docker-compose logs -f autoscaler

# Clean up
docker-compose down
```

## Next Steps

1. **Local Testing**: Follow [docs/LOCAL_SETUP.md](docs/LOCAL_SETUP.md)
2. **OpenShift Deployment**: Follow [docs/OPENSHIFT_SETUP.md](docs/OPENSHIFT_SETUP.md)
3. **Build Images**: Run `./scripts/build-image.sh`

## Project Highlights

✨ **Features:**
- Local auto-scaling with Docker Compose
- Production-ready OpenShift deployment with KEDA
- Kafka lag-based scaling
- Prometheus metrics
- Multiple load patterns for testing
- Comprehensive documentation

🏗️ **Architecture:**
- Python-based consumer with health checks
- Load generator with 5 patterns (spike, sustained, wave, burst, ramp)
- Auto-scaler monitoring consumer lag
- KEDA for production Kubernetes scaling
- Complete observability with Prometheus/Grafana

📦 **Included:**
- Docker Compose for local development
- OpenShift manifests (Kafka, Consumer, KEDA)
- Build and test scripts
- Detailed setup guides
- Troubleshooting documentation

## Support

- 📖 Documentation: Check the `docs/` folder
- 🐛 Issues: https://github.com/vishalsde2020/Kafka-POC/issues
- 💬 Questions: Open a GitHub Discussion

---

**Ready to deploy? Start with `docs/LOCAL_SETUP.md`!**
