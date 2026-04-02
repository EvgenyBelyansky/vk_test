box.cfg{
    listen = 3301
}

local space = box.space.KV
if space == nil then
    space = box.schema.space.create('KV', {if_not_exists = true})
    space:format({
        {name = 'key', type = 'string'},
        {name = 'value', type = 'varbinary', is_nullable = true}
    })
    space:create_index('primary', {
        type = 'tree',
        parts = {'key'},
        if_not_exists = true
    })
end

print("KV space initialized")