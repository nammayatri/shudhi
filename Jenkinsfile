pipeline {
    
    agent {
        kubernetes {
	    	label 'dind-agent'
	    }
    }

    environment {
        PROD_ECR_REGISTRY    = '147728078333.dkr.ecr.ap-south-1.amazonaws.com'
        PROD_REGION          = 'ap-south-1'
        SANDBOX_ECR_REGISTRY = '463356420488.dkr.ecr.ap-south-1.amazonaws.com'
        SANDBOX_REGION       = 'ap-south-1'
        REPO_NAME            = 'shudhi'
        // TAG is set after checkout (see Checkout stage): a Groovy expression
        // here is rejected when the environment is built, which fails the run
        // before any stage starts
    }

    stages {
        stage('Checkout') {
            steps {
                script {
                    // Check out the branch tip, not the revision Jenkins recorded
                    // at its last branch scan: that recording goes stale (or points
                    // at a commit that no longer exists after a history rewrite)
                    // whenever scans don't run, and `checkout scm` then fails.
                    def scmVars
                    if (env.TAG_NAME) {
                        scmVars = checkout scm
                    } else {
                        scmVars = checkout([
                            $class           : 'GitSCM',
                            branches         : [[name: "refs/heads/${env.BRANCH_NAME}"]],
                            userRemoteConfigs: scm.userRemoteConfigs,
                        ])
                    }
                    env.TAG = scmVars.GIT_COMMIT.substring(0, 7)
                }
                echo "Image tag: ${env.TAG}"
            }
        }

        stage('Build Images') {
            parallel {
                stage('Sidecar') {
                    steps {
                        sh "docker build -t ${REPO_NAME}:${TAG} ."
                    }
                }
                // stage('Dashboard') {
                //     steps {
                //         sh "docker build -t ${REPO_NAME}-dashboard:${TAG} ./dashboard"
                //     }
                // }
            }
        }

        stage('Push to Prod ECR') {
            when {
                anyOf {
                    branch 'main'
                    buildingTag()
                }
            }
            steps {
                sh "aws ecr get-login-password --region ${PROD_REGION} | docker login --username AWS --password-stdin ${PROD_ECR_REGISTRY}"

                // Sidecar
                sh "docker tag ${REPO_NAME}:${TAG} ${PROD_ECR_REGISTRY}/${REPO_NAME}:${TAG}"
                sh "docker tag ${REPO_NAME}:${TAG} ${PROD_ECR_REGISTRY}/${REPO_NAME}:latest"
                sh "docker push ${PROD_ECR_REGISTRY}/${REPO_NAME}:${TAG}"
                sh "docker push ${PROD_ECR_REGISTRY}/${REPO_NAME}:latest"

                // Dashboard
                // sh "docker tag ${REPO_NAME}-dashboard:${TAG} ${PROD_ECR_REGISTRY}/${REPO_NAME}-dashboard:${TAG}"
                // sh "docker tag ${REPO_NAME}-dashboard:${TAG} ${PROD_ECR_REGISTRY}/${REPO_NAME}-dashboard:latest"
                // sh "docker push ${PROD_ECR_REGISTRY}/${REPO_NAME}-dashboard:${TAG}"
                // sh "docker push ${PROD_ECR_REGISTRY}/${REPO_NAME}-dashboard:latest"
            }
        }

        stage('Push to Sandbox ECR') {
            when {
                anyOf {
                    branch 'main'
                    buildingTag()
                }
            }
            steps {
                sh "aws ecr get-login-password --region ${SANDBOX_REGION} | docker login --username AWS --password-stdin ${SANDBOX_ECR_REGISTRY}"

                // Sidecar
                sh "docker tag ${REPO_NAME}:${TAG} ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}:${TAG}"
                sh "docker tag ${REPO_NAME}:${TAG} ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}:latest"
                sh "docker push ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}:${TAG}"
                sh "docker push ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}:latest"

                // Dashboard
                // sh "docker tag ${REPO_NAME}-dashboard:${TAG} ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}-dashboard:${TAG}"
                // sh "docker tag ${REPO_NAME}-dashboard:${TAG} ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}-dashboard:latest"
                // sh "docker push ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}-dashboard:${TAG}"
                // sh "docker push ${SANDBOX_ECR_REGISTRY}/${REPO_NAME}-dashboard:latest"
            }
        }
    }

    post {
        always {
            // env.X, not bare names: if the run fails before the environment
            // is set up, a bare name throws and hides the original error
            script {
                [env.PROD_ECR_REGISTRY, env.SANDBOX_ECR_REGISTRY].findAll { it }.each { reg ->
                    sh "docker logout ${reg} || true"
                }
            }
        }
        success {
            echo "Images pushed to both ECRs with tag: ${env.TAG}"
        }
        failure {
            echo 'Build failed.'
        }
    }
}
