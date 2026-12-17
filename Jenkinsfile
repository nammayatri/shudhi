pipeline {
    
    agent {
        kubernetes {
	    	label 'dind-agent'
	    }
    }

    environment {
        PROD_ECR_REGISTRY    = '147728078333.dkr.ecr.ap-south-1.amazonaws.com'
        PROD_REGION          = 'ap-south-1'
        GCP_AR_HOST          = 'asia-south1-docker.pkg.dev'
        GCP_AR_REPO          = 'asia-south1-docker.pkg.dev/ny-prod/utils'
        REPO_NAME            = 'shudhi'
        // TAG is set after checkout (see Checkout stage): a Groovy expression
        // here is rejected when the environment is built, which fails the run
        // before any stage starts
    }

    stages {
        stage('Checkout') {
            steps {
                script {
                    // Check out the tip of the branch (or the tag) being built.
                    // Neither `checkout scm` nor any use of `scm` works here: in a
                    // multibranch job both resolve the revision recorded at the last
                    // branch scan, and when that is stale or gone (scans don't run,
                    // history was rewritten) they fail with "Could not determine
                    // exact tip revision".
                    def ref = env.TAG_NAME ? "refs/tags/${env.TAG_NAME}" : "refs/heads/${env.BRANCH_NAME}"
                    def scmVars = checkout([
                        $class           : 'GitSCM',
                        branches         : [[name: ref]],
                        userRemoteConfigs: [[
                            url          : 'git@github.com:nammayatri/shudhi.git',
                            credentialsId: '1',
                            refspec      : '+refs/heads/*:refs/remotes/origin/* +refs/tags/*:refs/tags/*',
                        ]],
                    ])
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

        stage('Push to GCP Artifact Registry') {
            when {
                anyOf {
                    branch 'main'
                    buildingTag()
                }
            }
            steps {
                withCredentials([file(credentialsId: 'gcp-sa-key-prod', variable: 'GCP_KEY_FILE')]) {
                    sh 'cat "$GCP_KEY_FILE" | docker login -u _json_key --password-stdin "https://$GCP_AR_HOST"'
                }
                sh "docker tag ${REPO_NAME}:${TAG} ${GCP_AR_REPO}/${REPO_NAME}:${TAG}"
                sh "docker tag ${REPO_NAME}:${TAG} ${GCP_AR_REPO}/${REPO_NAME}:latest"
                sh "docker push ${GCP_AR_REPO}/${REPO_NAME}:${TAG}"
                sh "docker push ${GCP_AR_REPO}/${REPO_NAME}:latest"
            }
        }
    }

    post {
        always {
            // env.X, not bare names: if the run fails before the environment
            // is set up, a bare name throws and hides the original error
            script {
                [env.PROD_ECR_REGISTRY, env.GCP_AR_HOST].findAll { it }.each { reg ->
                    sh "docker logout ${reg} || true"
                }
            }
        }
        success {
            echo "Image pushed to ECR and GCP Artifact Registry with tag: ${env.TAG}"
        }
        failure {
            echo 'Build failed.'
        }
    }
}
