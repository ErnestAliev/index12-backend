'use strict';

function canReadAllOperations(team) {
  return team.owner === true || team.role === 'director';
}

function operationCreator(team, operation, creationMessage) {
  // A forwarded operation belongs to its creator, never to the forwarder.
  const value = operation.createdBy;
  const created = value ? String(value._id || value) :
    creationMessage?.kind === 'finance_operation' ? String(creationMessage.authorId || '') : '';
  return created === String(team.workspace.userId) ? 'owner:' + team.workspace.userId : created;
}

module.exports = { canReadAllOperations, operationCreator };
