(function () {
    'use strict';

    angular.module('ariaNg').constant('ariaNgBuildConfiguration', {
        buildVersion: '${ARIANG_VERSION}',
        buildCommit: '${ARIANG_BUILD_COMMIT}',
        rpcProxyPath: '${ARIANG_RPC_PROXY_PATH}'
    });
}());
