pipeline {
    tools {
        git "Default"
    }
    agent {
        label "stargaze-builder"
    }
    environment {
        ENV_FILE=credentials("naidee-ingestion-service-prod")
    }
    stages {
        stage("Setup Environment") {
            steps {
                echo "⚙️ Creating environment file with credentials..."
                sh 'cp $ENV_FILE .env'
            }
        }
        stage("Ensure Network") {
            steps {
                echo "🌐 Making sure the shared docker network exists..."
                sh '''
                NETWORK=$(grep -E '^DOCKER_NETWORK=' .env | cut -d= -f2- | tr -d '"')
                NETWORK=${NETWORK:-naidee-network}
                docker network inspect "$NETWORK" >/dev/null 2>&1 || docker network create "$NETWORK"
                '''
            }
        }
        stage("Run Container") {
            steps {
                script {
                    echo "🐳 Starting Docker container ..."
                    sh "docker compose up -d --build --remove-orphans || docker-compose up -d --build --remove-orphans"
                }
            }
        }
        stage("Health Check") {
            steps {
                echo "🩺 Waiting for the app container to report healthy..."
                sh '''
                for i in $(seq 1 30); do
                    STATUS=$(docker inspect -f '{{.State.Health.Status}}' naidee-ingestion-service 2>/dev/null || echo "missing")
                    if [ "$STATUS" = "healthy" ]; then
                        echo "✅ App container is healthy"
                        exit 0
                    fi
                    echo "⏳ status: $STATUS ($i/30)"
                    sleep 5
                done
                echo "❌ App container did not become healthy, last logs:"
                docker logs --tail 100 naidee-ingestion-service || true
                exit 1
                '''
            }
        }
    }
    post {
        success {
            echo "🎉 Deployment successful!"
        }
        failure {
            echo "🚨 Deployment failed!"
        }
        always {
            echo "🧹 Cleaning up environment file..."
            sh 'rm -f .env'
        }
    }
}
