import {defineSlot} from '@tabularis/plugin-api';
import Form from './Form';

const slot = defineSlot('connection-modal.extra_fields', ({context}) => <Form context={context} />);
export default slot.component;
