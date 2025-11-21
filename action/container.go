package action

import "sync"

type Container struct {
	elements     []Element
	deliveryTags []uint64
	mutex        *sync.Mutex // Fixed typo: mutext -> mutex
}

func NewContainer() *Container {
	return &Container{
		elements:     []Element{},
		deliveryTags: []uint64{},
		mutex:        &sync.Mutex{},
	}
}

func (c *Container) Add(element Element, deliveryTag uint64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.elements = append(c.elements, element)
	c.deliveryTags = append(c.deliveryTags, deliveryTag)
}

func (c *Container) Clear() {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.elements = nil
	c.deliveryTags = nil
}

func (c *Container) Length() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return len(c.elements)
}

func (c *Container) Elements() []Element {
	return c.elements
}

func (c *Container) DeliveryTags() []uint64 {
	return c.deliveryTags
}
