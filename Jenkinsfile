pipeline {
    agent any
    parameters { booleanParam(name: 'DEPLOY_AZURE', defaultValue: false, description: 'Deploy to prepared sandbox only') }
    stages {
        stage('Checkout') { steps { checkout scm } }
        stage('Test') { steps { sh 'python3 -m unittest discover -s tests -v' } }
        stage('Syntax check') { steps { sh 'python3 -m compileall -q src notebooks tests' } }
        stage('Deploy sandbox') {
            when { expression { params.DEPLOY_AZURE && env.BRANCH_NAME == 'main' } }
            steps {
                withCredentials([
                    usernamePassword(credentialsId: 'azure-deploy-sp', usernameVariable: 'ARM_CLIENT_ID', passwordVariable: 'ARM_CLIENT_SECRET'),
                    string(credentialsId: 'azure-tenant', variable: 'ARM_TENANT_ID'),
                    string(credentialsId: 'azure-subscription', variable: 'ARM_SUBSCRIPTION_ID'),
                    string(credentialsId: 'azure-resource-group', variable: 'AZURE_RESOURCE_GROUP'),
                    file(credentialsId: 'portfolio-arm-parameters', variable: 'ARM_PARAMETERS')
                ]) {
                    sh 'bash deployment/deploy.sh'
                }
            }
        }
    }
}
