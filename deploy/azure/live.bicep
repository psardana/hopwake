// Hopwake on Azure (ADR 0033): the journey service as one Container
// App at Azure's default address, and one Arm VM, reachable only from the
// Container Apps subnet, running ClickHouse, the collector, the taps and both
// projects' pipelines with docker compose. The Azure IoT Hub project's hub and
// Event Hubs namespace are here too. scripts/azure-live.sh deploys this file;
// Every secret lives in the Key Vault: the Container App reads its own from
// there, and the VM fetches its own at each deploy, both with their managed
// identities. No secret is a parameter of this file.

param location string = resourceGroup().location
@description('Value of the app tag every resource carries.')
param tag string = 'hopwake'
@description('Short unique name for the hub, the namespace and the registry.')
param name string
@description('The journey service image; the first deployment uses a placeholder.')
param journeyImage string = 'mcr.microsoft.com/k8se/quickstart:latest'
@description('The VM admin\'s public SSH key. No port is open for it; the VM is managed with run-command.')
param sshPublicKey string
@description('The device whose messages the pipeline\'s telemetry route stops delivering (a standing fault to watch); empty for none.')
param stopDevice string = 'dev-00003'

@description('Whether to create the journey service yet: the first run creates the registry, then pushes its image.')
param withApp bool = true
@description('The journey service\'s fewest replicas: 1 while the deployment runs, 0 while it is stopped (scripts/azure-live.sh stop).')
@minValue(0)
@maxValue(1)
param appMinReplicas int = 1
@description('Object ID of whoever deploys: may set the vault\'s secrets.')
param deployerObjectId string

var tags = {app: tag}
var dataIp = '10.40.1.4'
var acrPull = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '7f951dda-4ed3-4680-a7ca-43fe172d538d')
var registryName = take(replace('${name}acr', '-', ''), 50)
var secretsUser = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', '4633458b-17de-408a-b874-0445c86b69e6')
var secretsOfficer = subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'b86a8fe4-44ce-4948-aee5-eccb2c155cd7')

// --- Network: apps (Container Apps) and data (the VM) -----------------------

resource dataNsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: 'hopwake-data'
  location: location
  tags: tags
  properties: {
    securityRules: [
      {
        name: 'clickhouse-from-apps'
        properties: {
          priority: 100, direction: 'Inbound', access: 'Allow', protocol: 'Tcp'
          sourceAddressPrefix: '10.40.0.0/27', sourcePortRange: '*'
          destinationAddressPrefix: dataIp, destinationPortRange: '9000'
        }
      }
      {
        // The energy-storage project's stand-in webhook (ADR 0034), where
        // the journey service's alerts go in this deployment.
        name: 'alerts-from-apps'
        properties: {
          priority: 110, direction: 'Inbound', access: 'Allow', protocol: 'Tcp'
          sourceAddressPrefix: '10.40.0.0/27', sourcePortRange: '*'
          destinationAddressPrefix: dataIp, destinationPortRange: '8099'
        }
      }
      {
        // Nothing else reaches the VM, from the network or the internet.
        name: 'nothing-else'
        properties: {
          priority: 200, direction: 'Inbound', access: 'Deny', protocol: '*'
          sourceAddressPrefix: '*', sourcePortRange: '*'
          destinationAddressPrefix: '*', destinationPortRange: '*'
        }
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' = {
  name: 'hopwake'
  location: location
  tags: tags
  properties: {
    addressSpace: {addressPrefixes: ['10.40.0.0/16']}
    subnets: [
      {
        name: 'apps'
        properties: {
          addressPrefix: '10.40.0.0/27'
          delegations: [{name: 'apps', properties: {serviceName: 'Microsoft.App/environments'}}]
        }
      }
      {
        name: 'data'
        properties: {
          addressPrefix: '10.40.1.0/28'
          networkSecurityGroup: {id: dataNsg.id}
        }
      }
    ]
  }
}

// --- The VM ----------------------------------------------------------------

resource dataIpOut 'Microsoft.Network/publicIPAddresses@2024-05-01' = {
  // Outbound only: the security group above lets nothing in.
  name: 'hopwake-data'
  location: location
  tags: tags
  sku: {name: 'Standard'}
  properties: {publicIPAllocationMethod: 'Static'}
}

resource nic 'Microsoft.Network/networkInterfaces@2024-05-01' = {
  name: 'hopwake-data'
  location: location
  tags: tags
  properties: {
    ipConfigurations: [
      {
        name: 'data'
        properties: {
          subnet: {id: '${vnet.id}/subnets/data'}
          privateIPAllocationMethod: 'Static'
          privateIPAddress: dataIp
          publicIPAddress: {id: dataIpOut.id}
        }
      }
    ]
  }
}

resource vm 'Microsoft.Compute/virtualMachines@2024-07-01' = {
  name: 'hopwake-data'
  location: location
  tags: tags
  identity: {type: 'SystemAssigned'}
  properties: {
    hardwareProfile: {vmSize: 'Standard_D2ps_v6'}
    storageProfile: {
      imageReference: {publisher: 'Canonical', offer: 'ubuntu-24_04-lts', sku: 'server-arm64', version: 'latest'}
      osDisk: {
        name: 'hopwake-data'
        createOption: 'FromImage'
        diskSizeGB: 64
        managedDisk: {storageAccountType: 'Premium_LRS'}
        deleteOption: 'Delete'
      }
    }
    osProfile: {
      computerName: 'hopwake-data'
      adminUsername: 'hopwake'
      customData: loadFileAsBase64('vm-init.yaml')
      linuxConfiguration: {
        disablePasswordAuthentication: true
        ssh: {publicKeys: [{path: '/home/hopwake/.ssh/authorized_keys', keyData: sshPublicKey}]}
      }
    }
    networkProfile: {networkInterfaces: [{id: nic.id, properties: {deleteOption: 'Delete'}}]}
  }
}

// --- Registry --------------------------------------------------------------

resource registry 'Microsoft.ContainerRegistry/registries@2023-07-01' = {
  name: registryName
  location: location
  tags: tags
  sku: {name: 'Basic'}
  properties: {adminUserEnabled: false}
}

resource vmPull 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(registry.id, vm.id, 'pull')
  scope: registry
  properties: {roleDefinitionId: acrPull, principalId: vm.identity.principalId, principalType: 'ServicePrincipal'}
}

resource appIdentity 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: 'hopwake-journey'
  location: location
  tags: tags
}

resource appPull 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(registry.id, appIdentity.id, 'pull')
  scope: registry
  properties: {roleDefinitionId: acrPull, principalId: appIdentity.properties.principalId, principalType: 'ServicePrincipal'}
}

// --- Secrets ---------------------------------------------------------------

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: take('${name}-kv', 24)
  location: location
  tags: tags
  properties: {
    tenantId: subscription().tenantId
    sku: {family: 'A', name: 'standard'}
    enableRbacAuthorization: true
    softDeleteRetentionInDays: 7
  }
}

resource deployerSets 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(vault.id, deployerObjectId, 'officer')
  scope: vault
  properties: {roleDefinitionId: secretsOfficer, principalId: deployerObjectId, principalType: 'User'}
}

resource vmReads 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(vault.id, vm.id, 'read')
  scope: vault
  properties: {roleDefinitionId: secretsUser, principalId: vm.identity.principalId, principalType: 'ServicePrincipal'}
}

resource appReads 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(vault.id, appIdentity.id, 'read')
  scope: vault
  properties: {roleDefinitionId: secretsUser, principalId: appIdentity.properties.principalId, principalType: 'ServicePrincipal'}
}

// --- The Azure IoT Hub project: hub and namespace (as in ADR 0031) ----------

resource ns 'Microsoft.EventHub/namespaces@2024-01-01' = {
  name: name
  location: location
  tags: tags
  sku: {name: 'Standard', tier: 'Standard', capacity: 1}
  properties: {minimumTlsVersion: '1.2'}
}

resource telemetry 'Microsoft.EventHub/namespaces/eventhubs@2024-01-01' = {
  parent: ns
  name: 'telemetry'
  properties: {partitionCount: 2, messageRetentionInDays: 1}
}

resource hubSend 'Microsoft.EventHub/namespaces/authorizationRules@2024-01-01' = {
  parent: ns
  name: 'iothub-send'
  properties: {rights: ['Send']}
}

resource listen 'Microsoft.EventHub/namespaces/authorizationRules@2024-01-01' = {
  // For the tap and the store function: they only read.
  parent: ns
  name: 'hopwake-listen'
  properties: {rights: ['Listen']}
}

resource hub 'Microsoft.Devices/IotHubs@2023-06-30' = {
  name: name
  location: location
  tags: tags
  // B1: routing works on the basic tier; the simulators need no
  // cloud-to-device messages or twins. 400,000 messages a day.
  sku: {name: 'B1', capacity: 1}
  dependsOn: [telemetry]
  properties: {
    eventHubEndpoints: {events: {retentionTimeInDays: 1, partitionCount: 2}}
    routing: {
      endpoints: {
        eventHubs: [
          {name: 'telemetry', connectionString: '${hubSend.listKeys().primaryConnectionString};EntityPath=telemetry'}
        ]
        serviceBusQueues: []
        serviceBusTopics: []
        storageContainers: []
      }
      routes: [
        // Hopwake's, without a copy: everything the hub received, into the
        // hub's own built-in endpoint, read there over AMQP (ADR 0031). The
        // built-in endpoint is part of the hub's price.
        {name: 'builtin', source: 'DeviceMessages', condition: 'true', endpointNames: ['events'], isEnabled: true}
        // The pipeline's own route.
        {
          name: 'telemetry', source: 'DeviceMessages', isEnabled: true, endpointNames: ['telemetry']
          condition: empty(stopDevice) ? 'true' : '$connectionDeviceId != \'${stopDevice}\''
        }
      ]
      fallbackRoute: {name: '$fallback', source: 'DeviceMessages', condition: 'true', endpointNames: ['events'], isEnabled: false}
    }
  }
}

resource builtinGroup 'Microsoft.Devices/IotHubs/eventHubEndpoints/ConsumerGroups@2023-06-30' = {
  // The tap's own consumer group on the built-in endpoint.
  name: '${hub.name}/events/hopwake'
  properties: {name: 'hopwake'}
}

// --- The journey service ----------------------------------------------------

resource env 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: 'hopwake'
  location: location
  tags: tags
  properties: {
    // Consumption only: no Dedicated profile, so no management fee. No log
    // destination: logs are read live with az containerapp logs show.
    workloadProfiles: [{name: 'Consumption', workloadProfileType: 'Consumption'}]
    vnetConfiguration: {infrastructureSubnetId: '${vnet.id}/subnets/apps', internal: false}
  }
}

resource journey 'Microsoft.App/containerApps@2024-03-01' = if (withApp) {
  name: 'hopwake'
  location: location
  tags: tags
  dependsOn: [appPull, appReads]
  identity: {type: 'UserAssigned', userAssignedIdentities: {'${appIdentity.id}': {}}}
  properties: {
    environmentId: env.id
    workloadProfileName: 'Consumption'
    configuration: {
      ingress: {external: true, targetPort: 8090, transport: 'http', allowInsecure: false}
      registries: [{server: registry.properties.loginServer, identity: appIdentity.id}]
      secrets: [for k in ['session-key', 'oidc-client-id', 'oidc-client-secret', 'access-yaml', 'clickhouse-journey-password']: {
        name: k
        keyVaultUrl: '${vault.properties.vaultUri}secrets/${k}'
        identity: appIdentity.id
      }]
    }
    template: {
      containers: [
        {
          name: 'journey'
          image: journeyImage
          resources: {cpu: json('0.25'), memory: '0.5Gi'}
          env: [
            {name: 'JOURNEY_PROJECTS', value: '/etc/hopwake/projects/projects.yaml'}
            {name: 'JOURNEY_CLICKHOUSE', value: '${dataIp}:9000'}
            {name: 'JOURNEY_USER', value: 'hopwake_journey'}
            {name: 'JOURNEY_PASSWORD', secretRef: 'clickhouse-journey-password'}
            {name: 'HOPWAKE_ACCESS', value: '/etc/hopwake/access/access.yaml'}
            {name: 'HOPWAKE_OIDC_ISSUER', value: 'https://accounts.google.com'}
            {name: 'HOPWAKE_OIDC_CLIENT_ID', secretRef: 'oidc-client-id'}
            {name: 'HOPWAKE_OIDC_CLIENT_SECRET', secretRef: 'oidc-client-secret'}
            {name: 'HOPWAKE_PUBLIC_URL', value: 'https://hopwake.${env.properties.defaultDomain}'}
            {name: 'HOPWAKE_SESSION_KEY', secretRef: 'session-key'}
            // Alerts from projects whose rules send to a webhook (ADR 0034):
            // here the stand-in on the data VM.
            {name: 'HOPWAKE_ALERT_WEBHOOK_URL', value: 'http://${dataIp}:8099/hook'}
          ]
          volumeMounts: [{volumeName: 'access', mountPath: '/etc/hopwake/access'}]
        }
      ]
      volumes: [{name: 'access', storageType: 'Secret', secrets: [{secretRef: 'access-yaml', path: 'access.yaml'}]}]
      scale: {minReplicas: appMinReplicas, maxReplicas: 1}
    }
  }
}

output publicUrl string = 'https://hopwake.${env.properties.defaultDomain}'
output vault string = vault.name
output registry string = registry.properties.loginServer
output eventHubsKafka string = '${name}.servicebus.windows.net:9093'
output iotHubHost string = '${name}.azure-devices.net'
