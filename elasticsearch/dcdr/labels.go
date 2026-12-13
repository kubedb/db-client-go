/*
Copyright AppsCode Inc. and Contributors

Licensed under the AppsCode Community License 1.0.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://github.com/appscode/licenses/raw/1.0.0/AppsCode-Community-1.0.0.md

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dcdr

// ActiveDCLabel marks the pods of the data center that currently accepts writes. For a DC-DR
// Elasticsearch opted into coordinator-local routing, the client search/index endpoint (the <db>
// Service and its kubeslice ServiceExport) selects pods carrying this label set to "true", and the
// elected-master coordinator sets it on its data center's pods when the marker names its DC and
// removes it when fenced. So client routing follows the label the coordinator moves — like the
// kubedb.com/role label mysql/milvus use — and re-points to the new active DC without the operator.
const ActiveDCLabel = "dr.kubedb.com/active"

// ActiveDCLabelValue is the value ActiveDCLabel carries on an active data center's pods.
const ActiveDCLabelValue = "true"
