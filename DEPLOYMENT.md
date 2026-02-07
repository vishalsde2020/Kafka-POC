# Deployment Guide - GitHub Setup

This guide shows how to push the Kafka auto-scaling POC to your GitHub repository.

## Prerequisites

- Git installed on your machine
- GitHub account
- Access to repository: https://github.com/vishalsde2020/Kafka-POC

## Initial Setup

### 1. Clone Repository (if not already done)

```bash
git clone https://github.com/vishalsde2020/Kafka-POC.git
cd Kafka-POC
```

### 2. Copy Project Files

If you're starting with the project files in a separate directory:

```bash
# Copy all files to the repository
cp -r /path/to/kafka-autoscale/* .
```

## Git Workflow

### 1. Configure Git (if first time)

```bash
# Set your identity
git config --global user.name "Your Name"
git config --global user.email "your.email@example.com"

# Optional: Set default branch name
git config --global init.defaultBranch main
```

### 2. Check Repository Status

```bash
# View current status
git status

# You should see all the new files as untracked
```

### 3. Stage All Files

```bash
# Add all files to staging
git add .

# Or add specific directories
git add README.md docker-compose.yml requirements.txt
git add consumer/ producer/ autoscaler/
git add openshift/ docs/ scripts/
git add Dockerfile.* prometheus.yml .gitignore
```

### 4. Commit Changes

```bash
# Commit with descriptive message
git commit -m "Initial commit: Kafka consumer auto-scaling POC

- Local Docker Compose setup with auto-scaler
- OpenShift deployment with KEDA
- Python-based consumer, producer, and autoscaler
- Comprehensive documentation
- Build and test scripts
- Prometheus monitoring integration"
```

### 5. Push to GitHub

```bash
# Push to main branch
git push origin main

# Or if you're using master branch
git push origin master
```

## Verify Upload

1. Go to https://github.com/vishalsde2020/Kafka-POC
2. Refresh the page
3. You should see all files uploaded

## Alternative: Using GitHub CLI

If you have GitHub CLI installed:

```bash
# Login to GitHub
gh auth login

# Create repository (if it doesn't exist)
gh repo create Kafka-POC --public --source=. --remote=origin

# Push code
git push -u origin main
```

## Project Structure on GitHub

After pushing, your repository should look like:

```
Kafka-POC/
├── README.md                    # Main documentation
├── docker-compose.yml           # Local development
├── requirements.txt             # Python dependencies
├── prometheus.yml               # Prometheus config
├── .gitignore                   # Git ignore rules
├── Dockerfile.consumer          # Consumer image
├── Dockerfile.producer          # Producer image
├── Dockerfile.autoscaler        # Autoscaler image
├── consumer/
│   └── consumer.py             # Consumer application
├── producer/
│   └── producer.py             # Load generator
├── autoscaler/
│   └── autoscaler.py           # Auto-scaler logic
├── openshift/
│   ├── kafka-cluster.yaml      # Kafka deployment
│   ├── consumer-deployment.yaml # Consumer deployment
│   └── keda-scaledobject.yaml  # KEDA configuration
├── docs/
│   ├── LOCAL_SETUP.md          # Local setup guide
│   └── OPENSHIFT_SETUP.md      # OpenShift guide
└── scripts/
    ├── build-image.sh          # Build script
    └── test-scaling.sh         # Test script
```

## Making Updates

When you make changes:

```bash
# Check what changed
git status
git diff

# Stage and commit
git add .
git commit -m "Description of changes"

# Push to GitHub
git push origin main
```

## Creating Releases

### Tag a Release

```bash
# Create annotated tag
git tag -a v1.0.0 -m "Release version 1.0.0"

# Push tags to GitHub
git push origin v1.0.0

# Or push all tags
git push --tags
```

### Create GitHub Release

1. Go to https://github.com/vishalsde2020/Kafka-POC/releases
2. Click "Create a new release"
3. Select your tag (e.g., v1.0.0)
4. Add release notes
5. Attach binaries if needed
6. Publish release

## Setting Up GitHub Actions (Optional)

Create `.github/workflows/build.yml` for CI/CD:

```yaml
name: Build and Test

on:
  push:
    branches: [ main, master ]
  pull_request:
    branches: [ main, master ]

jobs:
  build:
    runs-on: ubuntu-latest
    
    steps:
    - uses: actions/checkout@v3
    
    - name: Set up Python
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'
    
    - name: Install dependencies
      run: |
        pip install -r requirements.txt
    
    - name: Build Docker images
      run: |
        docker build -f Dockerfile.consumer -t kafka-consumer .
        docker build -f Dockerfile.producer -t kafka-producer .
        docker build -f Dockerfile.autoscaler -t kafka-autoscaler .
    
    - name: Test Docker Compose
      run: |
        docker-compose up -d
        sleep 30
        docker-compose ps
        docker-compose down
```

## Repository Settings

### Enable GitHub Pages (for documentation)

1. Go to Settings → Pages
2. Select branch: main
3. Select folder: /docs
4. Save

Your documentation will be available at:
`https://vishalsde2020.github.io/Kafka-POC/`

### Add Topics

Add relevant topics to help others find your project:
- kafka
- auto-scaling
- kubernetes
- openshift
- keda
- docker-compose
- python
- consumer-group
- microservices

### Configure Branch Protection

Settings → Branches → Add rule:
- Require pull request reviews
- Require status checks to pass
- Require branches to be up to date

## Troubleshooting

### Authentication Issues

If you get authentication errors:

```bash
# Use Personal Access Token
git remote set-url origin https://YOUR_TOKEN@github.com/vishalsde2020/Kafka-POC.git

# Or use SSH
git remote set-url origin git@github.com:vishalsde2020/Kafka-POC.git
```

### Large Files

If you have large files (>100MB), use Git LFS:

```bash
# Install Git LFS
git lfs install

# Track large files
git lfs track "*.jar"
git lfs track "*.tar.gz"

# Add .gitattributes
git add .gitattributes
```

### Merge Conflicts

If you get conflicts:

```bash
# Pull latest changes
git pull origin main

# Resolve conflicts in files
# Then:
git add .
git commit -m "Resolve merge conflicts"
git push origin main
```

## Next Steps

After pushing to GitHub:

1. ✅ Add a comprehensive README
2. ✅ Set up GitHub Actions for CI/CD
3. ✅ Create GitHub Pages for documentation
4. ✅ Add issue templates
5. ✅ Create pull request template
6. ✅ Add contributing guidelines
7. ✅ Set up project board for tracking

## Useful Git Commands

```bash
# View commit history
git log --oneline --graph

# Create new branch
git checkout -b feature/new-feature

# Switch branches
git checkout main

# Merge branch
git merge feature/new-feature

# Undo last commit (keep changes)
git reset --soft HEAD~1

# Undo last commit (discard changes)
git reset --hard HEAD~1

# View remote repositories
git remote -v

# Update local repository
git fetch origin
git pull origin main
```

## Resources

- [Git Documentation](https://git-scm.com/doc)
- [GitHub Guides](https://guides.github.com/)
- [GitHub CLI](https://cli.github.com/)
